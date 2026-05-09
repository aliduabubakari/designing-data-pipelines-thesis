from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# DAG definition
dag = DAG(
    'airflow_db_cleanup',
    default_args=default_args,
    description='Periodically clean out old metadata entries from Airflow metadata database',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['maintenance', 'data_platform_maintenance'],
)


def print_configuration(**context):
    """
    Load and validate configuration parameters for the cleanup process.
    """
    DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
    ENABLE_DELETE = True
    PRINT_DELETES = False

    max_db_entry_age_in_days = Variable.get(
        'airflow_db_cleanup__max_db_entry_age_in_days',
        default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS
    )
    max_db_entry_age_in_days = int(max_db_entry_age_in_days)

    from datetime import datetime, timedelta
    max_date = datetime.now() - timedelta(days=max_db_entry_age_in_days)

    context['ti'].xcom_push(key='max_date', value=max_date.isoformat())
    context['ti'].xcom_push(key='enable_delete', value=ENABLE_DELETE)
    context['ti'].xcom_push(key='print_deletes', value=PRINT_DELETES)

    print(f"Configuration loaded: max_date={max_date}, enable_delete={ENABLE_DELETE}, print_deletes={PRINT_DELETES}")


def _get_cleanup_function(table_name, **kwargs):
    """
    Generic cleanup function for Airflow metadata tables.
    """
    def cleanup_callable(**context):
        from airflow.models import DagRun, TaskInstance, Log, XCom, SlaMiss, DagModel, TaskReschedule, TaskFail, \
            RenderedTaskInstanceFields, ImportError, BaseJob
        from airflow.utils import timezone
        from airflow.utils.session import provide_session
        from sqlalchemy import and_, func
        import logging

        ti = context['ti']
        max_date_str = ti.xcom_pull(task_ids='print_configuration', key='max_date')
        enable_delete = ti.xcom_pull(task_ids='print_configuration', key='enable_delete')
        print_deletes = ti.xcom_pull(task_ids='print_configuration', key='print_deletes')

        max_date = timezone.parse(max_date_str)

        # Map table name to model and age column
        model_map = {
            'dag_run': (DagRun, DagRun.execution_date),
            'task_instance': (TaskInstance, TaskInstance.execution_date),
            'log': (Log, Log.dttm),
            'xcom': (XCom, XCom.timestamp),
            'sla_miss': (SlaMiss, SlaMiss.execution_date),
            'dag': (DagModel, DagModel.last_scheduler_run),
            'task_reschedule': (TaskReschedule, TaskReschedule.start_date),
            'task_fail': (TaskFail, TaskFail.end_date),
            'rendered_task_instance_fields': (RenderedTaskInstanceFields, RenderedTaskInstanceFields.execution_date),
            'import_error': (ImportError, ImportError.timestamp),
            'job': (BaseJob, BaseJob.latest_heartbeat),
        }

        if table_name == 'session':
            # Special handling for sessions (not a standard Airflow model)
            from airflow.settings import Session
            session = Session()
            try:
                # Example: delete expired sessions (assuming a 'expiry' column)
                # This is illustrative; actual session cleanup may differ
                deleted_count = session.execute(
                    "DELETE FROM session WHERE expiry < :max_date",
                    {'max_date': max_date}
                ).rowcount
                session.commit()
                if print_deletes:
                    logging.info(f"Deleted {deleted_count} expired sessions.")
            finally:
                session.close()
            return

        if table_name not in model_map:
            raise ValueError(f"Unknown table: {table_name}")

        model, age_column = model_map[table_name]

        @provide_session
        def _do_cleanup(session=None):
            query = session.query(model).filter(age_column < max_date)

            # Special case for ImportError: do not delete by dag_id if specified
            if table_name == 'import_error':
                # In original Clairvoyant script, this is controlled by a flag;
                # we assume it's always safe to delete old import errors
                pass

            if print_deletes:
                count = query.count()
                logging.info(f"Would delete {count} records from {table_name} (older than {max_date})")

            if enable_delete:
                deleted = query.delete(synchronize_session=False)
                session.commit()
                logging.info(f"Deleted {deleted} records from {table_name}")
            else:
                logging.info(f"Delete disabled for {table_name}")

        _do_cleanup()

    return cleanup_callable


def analyze_query(**context):
    """
    Run database ANALYZE to update table statistics after cleanup.
    """
    from airflow.settings import engine
    from sqlalchemy import text

    with engine.connect() as conn:
        # Analyze all tables that were cleaned
        tables = [
            'dag_run', 'task_instance', 'log', 'xcom', 'sla_miss', 'dag',
            'task_reschedule', 'task_fail', 'rendered_task_instance_fields',
            'import_error', 'job', 'session'
        ]
        for table in tables:
            try:
                conn.execute(text(f"ANALYZE {table}"))
            except Exception as e:
                print(f"Warning: ANALYZE failed for table {table}: {e}")


# Task: print_configuration
task_print_configuration = PythonOperator(
    task_id='print_configuration',
    python_callable=print_configuration,
    dag=dag,
)

# Cleanup tasks
cleanup_tasks = []
table_names = [
    'dag_run', 'task_instance', 'log', 'xcom', 'sla_miss', 'dag',
    'task_reschedule', 'task_fail', 'rendered_task_instance_fields',
    'import_error', 'job'
]

for table in table_names:
    task = PythonOperator(
        task_id=f'cleanup_{table.replace("_", "").title()}',
        python_callable=_get_cleanup_function(table),
        dag=dag,
    )
    cleanup_tasks.append(task)
    task_print_configuration >> task

# Special cleanup for sessions
task_cleanup_sessions = PythonOperator(
    task_id='cleanup_sessions',
    python_callable=_get_cleanup_function('session'),
    dag=dag,
)
task_print_configuration >> task_cleanup_sessions
cleanup_tasks.append(task_cleanup_sessions)

# Final analyze task
task_analyze_query = PythonOperator(
    task_id='analyze_query',
    python_callable=analyze_query,
    dag=dag,
)

# Set dependencies: all cleanup tasks must finish before analyze
for task in cleanup_tasks:
    task >> task_analyze_query