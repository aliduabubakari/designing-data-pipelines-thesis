import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor

# Constants derived from description
BASE_LOG_FOLDER = os.environ.get("BASE_LOG_FOLDER", "/opt/airflow/logs")
LOG_CLEANUP_PROCESS_LOCK_FILE = "/tmp/log_cleanup_process.lock"
MAX_LOG_AGE_IN_DAYS = 7  # Default value for configuration:maxLogAgeInDays
SLEEP_TIME = 3

default_args = {
    'owner': 'infrastructure_maintenance',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='peterbull__bodhi-cast__log_cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['infrastructure_maintenance', 'cleanup'],
) as dag:

    start = EmptyOperator(
        task_id='start'
    )

    # The description implies a lock file mechanism. 
    # While the mechanism for 'start' was 'unknown', in a production environment 
    # we use a sensor or a check to ensure the lock file doesn't exist or is handled.
    # However, following the specific step mapping:
    
    # log_cleanup_worker_num_1_dir_0
    # Mechanism: shell_command
    # Inputs: maxLogAgeInDays, directory, sleep_time
    # Outputs: LOG_CLEANUP_PROCESS_LOCK_FILE
    
    # We construct a shell command that:
    # 1. Creates the lock file
    # 2. Performs the cleanup (simulated via find/delete)
    # 3. Sleeps for the specified time
    # 4. Removes the lock file
    
    cleanup_command = (
        f"touch {LOG_CLEANUP_PROCESS_LOCK_FILE} && "
        f"find {BASE_LOG_FOLDER} -type f -mtime +{MAX_LOG_AGE_IN_DAYS} -delete && "
        f"sleep {SLEEP_TIME} && "
        f"rm -f {LOG_CLEANUP_PROCESS_LOCK_FILE}"
    )

    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=cleanup_command,
    )

    # Define dependencies
    start >> log_cleanup_worker_num_1_dir_0