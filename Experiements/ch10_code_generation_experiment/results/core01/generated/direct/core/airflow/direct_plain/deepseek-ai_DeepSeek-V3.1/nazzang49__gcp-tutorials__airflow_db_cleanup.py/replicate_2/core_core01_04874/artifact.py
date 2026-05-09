from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.db import provide_session
from airflow.models import DagRun, TaskInstance, Log, XCom, SlaMiss, DagModel, TaskReschedule, TaskFail, RenderedTaskInstanceFields, ImportError, BaseJob
from sqlalchemy import func, and_
from airflow.utils.session import create_session

DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

def print_configuration(**kwargs):
    from airflow.models import Variable
    max_age_days = Variable.get("airflow_db_cleanup__max_db_entry_age_in_days", default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS)
    try:
        max_age_days = int(max_age_days)
    except ValueError:
        max_age_days = DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
    max_date = datetime.now() - timedelta(days=max_age_days)
    print(f"Configuration: max_age_days={max_age_days}, ENABLE_DELETE={ENABLE_DELETE}, PRINT_DELETES={PRINT_DELETES}")
    return max_date.isoformat()

def cleanup_table(model, max_date_str, age_check_column='execution_date', keep_last=True, keep_last_filters=None, keep_last_group_by=None, do_not_delete_by_dag_id=None):
    max_date = datetime.fromisoformat(max_date_str)
    with create_session() as session:
        query = session.query(model).filter(getattr(model, age_check_column) < max_date)
        
        if do_not_delete_by_dag_id:
            query = query.filter(model.dag_id.notin_(do_not_delete_by_dag_id))
            
        if keep_last:
            subquery = session.query(getattr(model, keep_last_group_by if keep_last_group_by else 'dag_id'), func.max(getattr(model, age_check_column)).label('max_date'))
            if keep_last_filters:
                for filter_cond in keep_last_filters:
                    subquery = subquery.filter(filter_cond)
            if keep_last_group_by:
                subquery = subquery.group_by(getattr(model, keep_last_group_by))
            else:
                subquery = subquery.group_by(model.dag_id)
            last_entries = subquery.subquery()
            query = query.filter(~and_(getattr(model, keep_last_group_by if keep_last_group_by else 'dag_id') == last_entries.c[keep_last_group_by if keep_last_group_by else 'dag_id'], 
                                      getattr(model, age_check_column) == last_entries.c.max_date))
        
        if ENABLE_DELETE:
            count = query.count()
            if PRINT_DELETES:
                print(f"Deleting {count} entries from {model.__tablename__}")
            query.delete(synchronize_session=False)
            session.commit()
        else:
            count = query.count()
            if PRINT_DELETES:
                print(f"Would delete {count} entries from {model.__tablename__} (dry run)")

def cleanup_DagRun(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    cleanup_table(DagRun, max_date_str, age_check_column='execution_date', keep_last=True, keep_last_filters=None, keep_last_group_by='dag_id')

def cleanup_TaskInstance(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    cleanup_table(TaskInstance, max_date_str, age_check_column='execution_date', keep_last=True)

def cleanup_Log(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    cleanup_table(Log, max_date_str, age_check_column='dttm', keep_last=False)

def cleanup_XCom(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    cleanup_table(XCom, max_date_str, age_check_column='timestamp', keep_last=False)

def cleanup_SlaMiss(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    cleanup_table(SlaMiss, max_date_str, age_check_column='execution_date', keep_last=False)

def cleanup_DagModel(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    # DagModel doesn't have execution_date, using last_parsed_time
    cleanup_table(DagModel, max_date_str, age_check_column='last_parsed_time', keep_last=False)

def cleanup_TaskReschedule(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    cleanup_table(TaskReschedule, max_date_str, age_check_column='execution_date', keep_last=True)

def cleanup_TaskFail(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    cleanup_table(TaskFail, max_date_str, age_check_column='execution_date', keep_last=True)

def cleanup_RenderedTaskInstanceFields(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    cleanup_table(RenderedTaskInstanceFields, max_date_str, age_check_column='execution_date', keep_last=True)

def cleanup_ImportError(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    # Assuming we want to keep import errors for active DAGs
    do_not_delete_by_dag_id = []  # Extend this list with DAG IDs to keep if needed
    cleanup_table(ImportError, max_date_str, age_check_column='timestamp', keep_last=False, do_not_delete_by_dag_id=do_not_delete_by_dag_id)

def cleanup_BaseJob(**kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration')
    cleanup_table(BaseJob, max_date_str, age_check_column='latest_heartbeat', keep_last=False)

def cleanup_sessions(**kwargs):
    # Cleanup expired sessions - implementation depends on session backend
    # Placeholder: using default session cleanup if applicable
    pass

def analyze_query(**kwargs):
    # Run ANALYZE on tables to update statistics
    # This is database-specific; here we assume PostgreSQL
    from airflow.settings import engine
    with engine.connect() as conn:
        tables = ['dag_run', 'task_instance', 'log', 'xcom', 'sla_miss', 'dag', 'task_reschedule', 'task_fail', 'rendered_task_instance_fields', 'import_error', 'job']
        for table in tables:
            conn.execute(f"ANALYZE {table};")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'airflow_db_cleanup',
    default_args=default_args,
    description='Periodically clean out old metadata entries from Airflow database tables',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['maintenance', 'database'],
) as dag:

    t_print_configuration = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
    )

    t_cleanup_DagRun = PythonOperator(
        task_id='cleanup_DagRun',
        python_callable=cleanup_DagRun,
    )

    t_cleanup_TaskInstance = PythonOperator(
        task_id='cleanup_TaskInstance',
        python_callable=cleanup_TaskInstance,
    )

    t_cleanup_Log = PythonOperator(
        task_id='cleanup_Log',
        python_callable=cleanup_Log,
    )

    t_cleanup_XCom = PythonOperator(
        task_id='cleanup_XCom',
        python_callable=cleanup_XCom,
    )

    t_cleanup_SlaMiss = PythonOperator(
        task_id='cleanup_SlaMiss',
        python_callable=cleanup_SlaMiss,
    )

    t_cleanup_DagModel = PythonOperator(
        task_id='cleanup_DagModel',
        python_callable=cleanup_DagModel,
    )

    t_cleanup_TaskReschedule = PythonOperator(
        task_id='cleanup_TaskReschedule',
        python_callable=cleanup_TaskReschedule,
    )

    t_cleanup_TaskFail = PythonOperator(
        task_id='cleanup_TaskFail',
        python_callable=cleanup_TaskFail,
    )

    t_cleanup_RenderedTaskInstanceFields = PythonOperator(
        task_id='cleanup_RenderedTaskInstanceFields',
        python_callable=cleanup_RenderedTaskInstanceFields,
    )

    t_cleanup_ImportError = PythonOperator(
        task_id='cleanup_ImportError',
        python_callable=cleanup_ImportError,
    )

    t_cleanup_BaseJob = PythonOperator(
        task_id='cleanup_BaseJob',
        python_callable=cleanup_BaseJob,
    )

    t_cleanup_sessions = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions,
    )

    t_analyze_query = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
    )

    t_print_configuration >> [
        t_cleanup_DagRun,
        t_cleanup_TaskInstance,
        t_cleanup_Log,
        t_cleanup_XCom,
        t_cleanup_SlaMiss,
        t_cleanup_DagModel,
        t_cleanup_TaskReschedule,
        t_cleanup_TaskFail,
        t_cleanup_RenderedTaskInstanceFields,
        t_cleanup_ImportError,
        t_cleanup_BaseJob,
        t_cleanup_sessions,
    ] >> t_analyze_query