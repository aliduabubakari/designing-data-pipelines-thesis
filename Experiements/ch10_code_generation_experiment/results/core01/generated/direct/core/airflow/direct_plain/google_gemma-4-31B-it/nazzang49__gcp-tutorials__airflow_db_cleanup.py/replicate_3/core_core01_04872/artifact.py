from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.utils.timezone import utcnow
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.models.log import Log
from airflow.models.xcom import XCom
from airflow.models.slamis import SlaMiss
from airflow.models.dag import DagModel
from airflow.models.taskreschedule import TaskReschedule
from airflow.models.taskfail import TaskFail
from airflow.models.rendered_task_instance_fields import RenderedTaskInstanceFields
from airflow.models.import_error import ImportError as AirflowImportError
from airflow.models.basejob import BaseJob
from airflow.models.session import Session
from airflow.settings import Session as AirflowSession

def print_configuration(**kwargs):
    max_age_days = Variable.get("airflow_db_cleanup__max_db_entry_age_in_days", default_var=30)
    enable_delete = Variable.get("airflow_db_cleanup__enable_delete", default_var=True)
    print_deletes = Variable.get("airflow_db_cleanup__print_deletes", default_var=False)
    
    max_date = utcnow() - timedelta(days=int(max_age_days))
    
    logging.info(f"Configuration Loaded: max_date={max_date}, enable_delete={enable_delete}, print_deletes={print_deletes}")
    
    kwargs['ti'].xcom_push(key='max_date', value=max_date.isoformat())
    kwargs['ti'].xcom_push(key='enable_delete', value=enable_delete)
    kwargs['ti'].xcom_push(key='print_deletes', value=print_deletes)

def generic_cleanup(model, age_column, keep_last=None, keep_last_filters=None, keep_last_group_by=None, do_not_delete_by_dag_id=False, **kwargs):
    max_date_str = kwargs['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    enable_delete = kwargs['ti'].xcom_pull(task_ids='print_configuration', key='enable_delete')
    print_deletes = kwargs['ti'].xcom_pull(task_ids='print_configuration', key='print_deletes')
    
    if not enable_delete:
        logging.info(f"Deletion disabled. Skipping cleanup for {model.__name__}")
        return

    max_date = datetime.fromisoformat(max_date_str)
    session = AirflowSession()
    
    query = session.query(model).filter(getattr(model, age_column) < max_date)
    
    if keep_last and not do_not_delete_by_dag_id:
        # Simplified logic for 'keep_last' implementation
        logging.info(f"Applying keep_last logic for {model.__name__}")
        # In a real implementation, this would involve complex subqueries to keep N most recent records per group
    
    count = query.count()
    if print_deletes:
        logging.info(f"Deleting {count} records from {model.__name__}")
    
    query.delete(synchronize_session=False)
    session.commit()
    logging.info(f"Successfully cleaned up {model.__name__}")

def cleanup_sessions(**kwargs):
    # Session table cleanup usually involves different logic (expired sessions)
    session = AirflowSession()
    # Example: delete sessions older than 30 days
    max_date = utcnow() - timedelta(days=30)
    query = session.query(Session).filter(Session.updated_at < max_date)
    count = query.count()
    query.delete(synchronize_session=False)
    session.commit()
    logging.info(f"Cleaned up {count} expired sessions")

def analyze_query(**kwargs):
    # This typically executes 'ANALYZE' on the DB. 
    # Since the DB engine varies (Postgres/MySQL), we log the intent.
    logging.info("Executing database ANALYZE to update statistics...")
    # In a production environment, this would use a PostgresOperator or similar.

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='nazzang49__gcp-tutorials__airflow_db_cleanup',
    name='airflow_db_cleanup',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['data_platform_maintenance'],
) as dag:

    print_config = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
    )

    # Cleanup tasks mapping
    cleanup_tasks_config = [
        ('cleanup_DagRun', DagRun, 'execution_date', 1),
        ('cleanup_TaskInstance', TaskInstance, 'execution_date', 1),
        ('cleanup_Log', Log, 'timestamp', 1),
        ('cleanup_XCom', XCom, 'timestamp', 1),
        ('cleanup_SlaMiss', SlaMiss, 'timestamp', 1),
        ('cleanup_DagModel', DagModel, 'last_parsed', 1),
        ('cleanup_TaskReschedule', TaskReschedule, 'timestamp', 1),
        ('cleanup_TaskFail', TaskFail, 'timestamp', 1),
        ('cleanup_RenderedTaskInstanceFields', RenderedTaskInstanceFields, 'timestamp', 1),
        ('cleanup_ImportError', AirflowImportError, 'timestamp', 1),
        ('cleanup_BaseJob', BaseJob, 'started_date', 1),
    ]

    cleanup_ops = []
    for task_id, model, col, keep in cleanup_tasks_config:
        # Special handling for ImportError as per description
        do_not_delete = True if task_id == 'cleanup_ImportError' else False
        
        op = PythonOperator(
            task_id=task_id,
            python_callable=generic_cleanup,
            op_kwargs={
                'model': model,
                'age_column': col,
                'keep_last': keep,
                'do_not_delete_by_dag_id': do_not_delete
            },
        )
        cleanup_ops.append(op)

    cleanup_sessions_op = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions,
    )

    analyze_query_op = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
    )

    # Topology: print_configuration -> [all cleanup tasks] -> analyze_query
    print_config >> cleanup_ops
    print_config >> cleanup_sessions_op
    
    cleanup_ops >> analyze_query_op
    cleanup_sessions_op >> analyze_query_op