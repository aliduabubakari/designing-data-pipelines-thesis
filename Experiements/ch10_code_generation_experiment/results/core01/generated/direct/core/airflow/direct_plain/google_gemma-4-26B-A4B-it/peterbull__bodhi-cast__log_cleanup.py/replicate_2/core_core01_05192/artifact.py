import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.file_sensor import FileSensor

# Constants derived from description
BASE_LOG_FOLDER = os.environ.get("BASE_LOG_FOLDER", "/opt/airflow/logs")
LOG_CLEANUP_PROCESS_LOCK_FILE = "/tmp/log_cleanup_process.lock"
MAX_LOG_AGE_IN_DAYS = 7  # Default value for configuration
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
    # we use a FileSensor or a check to ensure the lock file doesn't exist 
    # or is managed. Here we implement the worker task as described.
    
    # The worker task uses shell_command to clean logs.
    # We use a bash command that:
    # 1. Creates a lock file (as per Outputs description)
    # 2. Finds and deletes files older than X days in the directory
    # 3. Uses the sleep_time parameter
    
    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=(
            f"touch {LOG_CLEANUP_PROCESS_LOCK_FILE} && "
            f"find {BASE_LOG_FOLDER} -type f -mtime +{MAX_LOG_AGE_IN_DAYS} -delete && "
            f"sleep {SLEEP_TIME} && "
            f"rm -f {LOG_CLEANUP_PROCESS_LOCK_FILE}"
        ),
        env={
            'MAX_LOG_AGE_IN_DAYS': str(MAX_LOG_AGE_IN_DAYS),
            'BASE_LOG_FOLDER': BASE_LOG_FOLDER,
            'SLEEP_TIME': str(SLEEP_TIME)
        }
    )

    # Explicit dependency
    start >> log_cleanup_worker_num_1_dir_0