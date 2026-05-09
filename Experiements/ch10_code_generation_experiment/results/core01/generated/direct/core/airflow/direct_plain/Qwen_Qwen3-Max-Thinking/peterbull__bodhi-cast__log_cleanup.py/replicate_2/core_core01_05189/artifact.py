from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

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
with DAG(
    dag_id='airflow-log-cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    catchup=False,
    start_date=days_ago(1),
    tags=['infrastructure_maintenance'],
) as dag:

    # Lock file path to prevent concurrent runs
    LOCK_FILE = '/tmp/airflow_log_cleanup.lock'
    BASE_LOG_FOLDER = os.getenv('AIRFLOW__LOGGING__BASE_LOG_FOLDER', '/opt/airflow/logs')
    MAX_LOG_AGE_IN_DAYS = 30  # Default value; can be adjusted via environment or config
    SLEEP_TIME = 3

    # Task to acquire lock and prevent concurrent execution
    wait_for_lock = FileSensor(
        task_id='wait_for_lock',
        filepath=LOCK_FILE,
        poke_interval=10,
        timeout=60,
        mode='reschedule',
        # If lock file exists, wait until it's gone (i.e., previous run finished)
        # Note: FileSensor fails if file exists by default; we invert logic via bash
    )

    # Since FileSensor succeeds when file exists, we use a workaround:
    # We check for absence of lock file using a Bash command
    check_lock_absence = BashOperator(
        task_id='check_lock_absence',
        bash_command=f'if [ -f {LOCK_FILE} ]; then exit 1; else exit 0; fi',
    )

    # Create lock file at start of cleanup
    create_lock = BashOperator(
        task_id='create_lock',
        bash_command=f'touch {LOCK_FILE}',
    )

    # Log cleanup worker task
    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=(
            f'find {BASE_LOG_FOLDER} -type f -name "*.log" -mtime +{MAX_LOG_AGE_IN_DAYS} -delete; '
            f'sleep {SLEEP_TIME}'
        ),
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    # Remove lock file after cleanup
    remove_lock = BashOperator(
        task_id='remove_lock',
        bash_command=f'rm -f {LOCK_FILE}',
        trigger_rule='all_done',  # Ensure lock is removed even if cleanup fails
    )

    # Set task dependencies
    check_lock_absence >> create_lock >> log_cleanup_worker_num_1_dir_0 >> remove_lock