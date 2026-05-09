from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# Configuration constants
BASE_LOG_FOLDER = os.environ.get('AIRFLOW_LOGS', '/opt/airflow/logs')
MAX_LOG_AGE_DAYS = os.environ.get('MAX_LOG_AGE_DAYS', '30')
LOCK_FILE = "/tmp/log_cleanup_process.lock"

with DAG(
    dag_id='peterbull__bodhi-cast__log_cleanup',
    name='airflow-log-cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['infrastructure_maintenance'],
) as dag:

    # Step 1: start
    start = EmptyOperator(
        task_id='start',
    )

    # Step 2: log_cleanup_worker_num_1_dir_0
    # This task implements the shell_command mechanism.
    # It uses a lock file to prevent concurrent runs and finds files older than maxLogAgeInDays.
    # The sleep_time parameter is incorporated into the shell command.
    
    cleanup_command = (
        f"sleep 3 && "
        f"if [ -f {LOCK_FILE }]; then echo 'Lock file exists, skipping'; exit 1; fi && "
        f"touch {LOCK_FILE} && "
        f"find {BASE_LOG_FOLDER} -type f -mtime +{MAX_LOG_AGE_DAYS} -delete && "
        f"rm {LOCK_FILE}"
    )

    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=cleanup_command,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    # Define dependencies
    start >> log_cleanup_worker_num_1_dir_0