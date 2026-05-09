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
    # Get max age from Variable or use default
    max_db_entry_age_in_days = Variable.get("airflow_db_cleanup__max_db_entry_age_in_days", default_var=30)
    
    # Hardcoded parameters as per description
    enable_delete = True
    print_deletes = False
    
    # Calculate max_date (simulated logic for the purpose of the DAG)
    max_date = (datetime.now() - timedelta(days=int(max_db_entry_age_in_days))).isoformat()
    
    logging.info(f"Configuration Loaded: max_db_entry_age_in_days={max_db_entry_age_in_days}")
    logging.info(f"ENABLE_DELETE={enable_delete}, PRINT_DELETES={print_deletes}")
    logging.info(f"Calculated max_date={max_date}")
    
    # Push to XCom for downstream tasks
    context['ti'].xcom_push(key='max_date', value=max_date)
    context['ti'].xcom_push(key='enable_delete', value=enable_delete)

def generic_cleanup_task(table_name, **context):
    """Generic function to simulate cleaning up metadata tables."""
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    enable_delete = context['ti'].xcom_pull(task_ids='print_configuration', key='enable_delete')
    
    if not enable_delete:
        logging.info(f"Cleanup for {table_name} skipped because ENABLE_DELETE is False.")
        return

    logging.info(f"Cleaning up table: {table_name} where date < {max_date}")
    # In a real scenario, this would involve SQLAlchemy or a DB connection to execute:
    # DELETE FROM {table_name} WHERE {age_check_column} < {max_date}
    logging.info(f"Successfully cleaned {table_name}")

def cleanup_import_error_task(**context):
    """Specific cleanup for ImportError with extra parameter."""
    max_date = context['ti'].xcom_pull(task_ids='print_configuration', key='max_date')
    do_not_delete_by_dag_id = True # Default safe value
    logging.info(f"Cleaning up ImportError table. Max date: {max_date}. Do not delete by dag_id: {do_not_delete_by_dag_id}")

def cleanup_sessions_task(**context):
    """Specific cleanup for sessions."""
    logging.info("Cleaning up expired sessions from the session table.")

def analyze_query_task(**context):
    """Run database analyze to update statistics."""
    logging.info("Running database ANALYZE to update statistics after cleanup operations.")

with DAG(
    dag_id='airflow_db_cleanup',
    default_args=DEFAULT_ARGS,
    description='Periodically clean out old metadata entries from various database tables',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_platform_maintenance'],
) as dag:

    # 1. Configuration Task
    t_print_config = PythonOperator(
        task_id='print_configuration',
        python_callable=print_configuration,
    )

    # 2-12. Cleanup Tasks (Fan-out)
    # We define them individually to match the specific requirements/parameters described
    
    t_cleanup_dag_run = PythonOperator(
        task_id='cleanup_DagRun',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'dag_run'},
    )

    t_cleanup_task_instance = PythonOperator(
        task_id='cleanup_TaskInstance',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'task_instance'},
    )

    t_cleanup_log = PythonOperator(
        task_id='cleanup_Log',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'log'},
    )

    t_cleanup_xcom = PythonOperator(
        task_id='cleanup_XCom',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'xcom'},
    )

    t_cleanup_sla_miss = PythonOperator(
        task_id='cleanup_SlaMiss',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'sla_miss'},
    )

    t_cleanup_dag_model = PythonOperator(
        task_id='cleanup_DagModel',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'dag'},
    )

    t_cleanup_task_reschedule = PythonOperator(
        task_id='cleanup_TaskReschedule',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'task_reschedule'},
    )

    t_cleanup_task_fail = PythonOperator(
        task_id='cleanup_TaskFail',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'task_fail'},
    )

    t_cleanup_rendered_fields = PythonOperator(
        task_id='cleanup_RenderedTaskInstanceFields',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'rendered_task_instance_fields'},
    )

    t_cleanup_import_error = PythonOperator(
        task_id='cleanup_ImportError',
        python_callable=cleanup_import_error_task,
    )

    t_cleanup_base_job = PythonOperator(
        task_id='cleanup_BaseJob',
        python_callable=generic_cleanup_task,
        op_kwargs={'table_name': 'job'},
    )

    t_cleanup_sessions = PythonOperator(
        task_id='cleanup_sessions',
        python_callable=cleanup_sessions_task,
    )

    # 13. Analyze Task (Fan-in)
    t_analyze_query = PythonOperator(
        task_id='analyze_query',
        python_callable=analyze_query_task,
    )

    # Define Dependencies
    # print_configuration -> all cleanup tasks
    t_print_config >> [
        t_cleanup_dag_run,
        t_cleanup_task_instance,
        t_cleanup_log,
        t_cleanup_xcom,
        t_cleanup_sla_miss,
        t_cleanup_dag_model,
        t_cleanup_task_reschedule,
        t_cleanup_task_fail,
        t_cleanup_rendered_fields,
        t_cleanup_import_error,
        t_cleanup_base_job,
        t_cleanup_sessions
    ]

    # All cleanup tasks -> analyze_query
    [
        t_cleanup_dag_run,
        t_cleanup_task_instance,
        t_cleanup_log,
        t_cleanup_xcom,
        t_cleanup_sla_miss,
        t_cleanup_dag_model,
        t_cleanup_task_reschedule,
        t_cleanup_task_fail,
        t_cleanup_rendered_fields,
        t_cleanup_import_error,
        t_cleanup_base_job,
        t_cleanup_sessions
    ] >> t_analyze_query