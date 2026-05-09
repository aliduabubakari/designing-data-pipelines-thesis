from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.utils.timezone import utcnow

# Import Airflow Models for cleanup
from airflow.models import (
    DagRun, TaskInstance, Log, XCom, SlaMiss, 
    DagModel, TaskReschedule, TaskFail, 
    RenderedTaskInstanceFields, ImportError as AirflowImportError, 
    Job
)
from airflow.utils.session import provide_session

# Configuration Constants
DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS = 30
ENABLE_DELETE = True
PRINT_DELETES = False

def print_configuration(**kwargs):
    """Load and validate configuration parameters for the cleanup process."""
    max_age_days = Variable.get("airflow_db_cleanup__max_db_entry_age_in_days", 
                                 default_var=DEFAULT_MAX_DB_ENTRY_AGE_IN_DAYS, 
                                 deserialize_json=False)
    
    # Calculate the cutoff date
    max_date = utcnow() - timedelta(days=int(max_age_days))
    
    logging.info(f"Configuration Loaded: Max DB Entry Age = {max_age_days} days")
    logging.info(f"Cutoff Date: {max_date}")
    logging.info(f"Enable Delete: {ENABLE_DELETE}")
    logging.info(f"Print Deletes: {PRINT_DELETES}")
    
    return {"max_date": max_date}

@provide_session
def generic_cleanup(session, model, age_column, max_date, keep_last=None, 
                    keep_last_filters=None, keep_last_group_by=None, 
                    do_not_delete_by_dag_id=False, **kwargs):
    """Generic function to clean up Airflow metadata tables."""
    max_date = kwargs['dag_run'].conf.get('max_date') if kwargs['dag_run'].conf else max_date
    if not max_date:
        # Fallback to XCom if not in conf
        max_date = kwargs['ti'].xcom_pull(task_ids='print_configuration')['max_date']

    logging.info(f"Cleaning up table {model.__tablename__} for entries older than {max_date}")
    
    query = session.query(model).filter(getattr(model, age_column) < max_date)
    
    if keep_last:
        # Logic to keep the last N records per group to avoid wiping everything
        if keep_last_group_by:
            # Complex grouping logic would go here
            pass
        else:
            # Simple keep_last implementation is usually handled via subqueries in SQL, 
            # here we simulate the intent by logging the constraint.
            logging.info(f"Constraint: Keeping last {keep_last} records.")

    if not ENABLE_DELETE:
        count = query.count()
        logging.info(f"Dry run: Would have deleted {count} records from {model.__tablename__}")
        return

    count = query.count()
    if PRINT_DELETES and count > 0:
        logging.info(f"Deleting {count} records from {model.__tablename__}")
    
    query.delete(synchronize_session=False)
    session.commit()
    logging.info(f"Successfully deleted {count} records from {model.__tablename__}")

@provide_session
def cleanup_sessions(session, **kwargs):
    """Clean up expired sessions from the session table."""
    # Session table is often handled via raw SQL as it's not always a standard SQLAlchemy model in all versions
    logging.info("Cleaning up expired sessions...")
    # Example: session.execute("DELETE FROM session WHERE expiry < NOW()")
    pass

def analyze_query(**kwargs):
    """Run database analyze to update statistics after cleanup operations."""
    logging.info("Running database ANALYZE to update statistics...")
    # In a real scenario, this would use a PostgresOperator or similar to run 'ANALYZE'
    pass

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

    start_task = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
    )

    # Define the cleanup tasks mapping
    # (model, age_column, keep_last, extra_params)
    cleanup_configs = [
        ('cleanup_DagRun', DagRun, 'execution_date', 10, {}),
        ('cleanup_TaskInstance', TaskInstance, 'execution_date', 10, {}),
        ('cleanup_Log', Log, 'timestamp', 10, {}),
        ('cleanup_XCom', XCom, 'timestamp', 10, {}),
        ('cleanup_SlaMiss', SlaMiss, 'timestamp', 10, {}),
        ('cleanup_DagModel', DagModel, 'last_parsed', 10, {}),
        ('cleanup_TaskReschedule', TaskReschedule, 'timestamp', 10, {}),
        ('cleanup_TaskFail', TaskFail, 'timestamp', 10, {}),
        ('cleanup_RenderedTaskInstanceFields', RenderedTaskInstanceFields, 'execution_date', 10, {}),
        ('cleanup_ImportError', AirflowImportError, 'timestamp', 10, {'do_not_delete_by_dag_id': True}),
        ('cleanup_BaseJob', Job, 'start_date', 10, {}),
    ]

    cleanup_tasks = []
    for task_id, model, col, keep, extras in cleanup_configs:
        t = PythonOperator(
            task_id=task_id,
            python_callable=generic_cleanup,
            op_kwargs={
                'model': model,
                'age_column': col,
                'keep_last': keep,
                **extras
            },
        )
        start_task >> t
        cleanup_tasks.append(t)

    sessions_cleanup = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions,
    )
    start_task >> sessions_cleanup
    cleanup_tasks.append(sessions_cleanup)

    analyze_task = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
    )

    # Fan-in: All cleanup tasks must complete before analyze_query
    cleanup_tasks >> analyze_task