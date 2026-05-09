from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
import logging

# Default arguments for all tasks
DEFAULT_ARGS = {
    'owner': 'data_platform_maintenance',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def print_configuration(**context):
    """Load and validate configuration parameters for the cleanup process."""
    max_db_entry_age_in_days = Variable.get(
        "airflow_db_cleanup__max_db_entry_age_in_days", 
        default_var=30, 
        deserialize_json=False
    )
    # In a real scenario, these might come from Airflow Variables or Params
    enable_delete = True
    print_deletes = False
    
    # Calculate max_date based on age
    max_date = datetime.now() - timedelta(days=int(max_db_entry_age_in_days))
    
    logging.info(f"Configuration Loaded: max_db_entry_age_in_days={max_db_entry_age_in_days}")
    logging.info(f"Configuration Loaded: enable_delete={enable_delete}")
    logging.info(f"Configuration Loaded: print_deletes={print_deletes}")
    logging.info(f"Calculated max_date: {max_date}")
    
    # Push to XCom for downstream tasks
    context['ti'].xcom_push(key='max_date', value=max_date.isoformat())
    context['ti'].xcom_push(key='enable_delete', value=enable_delete)
    context['ti'].xcom_push(key='print_deletes', value=print_deletes)

def cleanup_task(table_name, **context):
    """Generic cleanup function for various metadata tables."""
    ti = context['ti']
    max_date_str = ti.xcom_pull(task_ids='print_configuration', key='max_date')
    enable_delete = ti.xcom_pull(task_ids='print_configuration', key='enable_delete')
    print_deletes = ti.xcom_pull(task_ids='print_configuration', key='print_deletes')
    
    if not enable_delete:
        logging.info(f"Cleanup disabled for {table_name}. Skipping.")
        return

    logging.info(f"Cleaning up table: {table_name}")
    logging.info(f"Targeting entries older than: {max_date_str}")
    
    if print_deletes:
        logging.info(f"[DRY RUN] Would delete entries from {table_name} older than {max_date_str}")
    else:
        logging.info(f"Executing DELETE for {table_name}...")
        # In a real implementation, this would use a SQLAlchemy session or Hook to execute SQL
        # e.g., session.query(Table).filter(Table.created_at < max_date).delete()
    
    logging.info(f"Successfully processed {table_name}")

def cleanup_import_error(table_name, **context):
    """Specialized cleanup for ImportError table."""
    ti = context['ti']
    max_date_str = ti.xcom_pull(task_ids='print_configuration', key='max_date')
    # Placeholder for 'do_not_delete_by_dag_id' logic
    do_not_delete_by_dag_id = [] 
    
    logging.info(f"Cleaning up {table_name} with exclusion list: {do_not_delete_by_dag_id}")
    logging.info(f"Targeting entries older than: {max_date_str}")

def cleanup_sessions(**context):
    """Clean up expired sessions from the session table."""
    logging.info("Cleaning up expired sessions from the session table...")

def analyze_query(**context):
    """Run database analyze to update statistics after cleanup operations."""
    logging.info("Running database ANALYZE to update statistics...")

with DAG(
    dag_id='airflow_db_cleanup',
    default_args=DEFAULT_ARGS,
    description='Periodically clean out old metadata entries from various database tables',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_platform_maintenance'],
) as dag:

    # 1. Configuration Step
    t_print_config = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
    )

    # 2. Cleanup Tasks (Fan-out)
    # We define a list of tables to clean to avoid repetitive code
    cleanup_tables = [
        'cleanup_DagRun',
        'cleanup_TaskInstance',
        'cleanup_Log',
        'cleanup_XCom',
        'cleanup_SlaMiss',
        'cleanup_DagModel',
        'cleanup_TaskReschedule',
        'cleanup_TaskFail',
        'cleanup_RenderedTaskInstanceFields',
        'cleanup_BaseJob',
    ]

    cleanup_tasks_objs = []
    for table in cleanup_tables:
        task = PythonOperator(
            task_id=table,
            python_callable=cleanup_task,
            op_kwargs={'table_name': table},
        )
        cleanup_tasks_objs.append(task)

    # Special case: ImportError
    t_cleanup_import_error = PythonOperator(
        task_id='cleanup_ImportError',
        python_callable=cleanup_import_error,
        op_kwargs={'table_name': 'import_error'},
    )
    cleanup_tasks_objs.append(t_cleanup_import_error)

    # Special case: Sessions
    t_cleanup_sessions = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions,
    )
    cleanup_tasks_objs.append(t_cleanup_sessions)

    # 3. Analyze Step (Fan-in)
    t_analyze_query = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query,
    )

    # Define Dependencies
    # print_configuration -> all cleanup tasks
    t_print_config >> cleanup_tasks_objs

    # all cleanup tasks -> analyze_query
    cleanup_tasks_objs >> t_analyze_query