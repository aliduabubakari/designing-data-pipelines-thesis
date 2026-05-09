import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash <<>> import BashOperator
from airflow.operators.python import PythonOperator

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

def create_lock_file():
    """
    Mechanism to handle the lock file requirement.
    In a real production environment, this might involve checking if the file exists.
    """
    with open(LOG_CLEANUP_PROCESS_LOCK_FILE, 'w') as f:
        f.write(f"Locked by process at {datetime.now()}")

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

    # The description implies the worker creates/uses a lock file.
    # We implement the shell command as requested.
    # The command logic: find files older than X days in directory and delete them.
    # We also ensure the lock file is handled.
    
    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=(
            f"touch {LOG_CLEANUP_PROCESS_LOCK_FILE} && "
            f"find {BASE_LOG_FOLDER} -type f -mtime +{MAX_LOG_AGE_IN_DAYS} -delete && "
            f"sleep {SLEEP_TIME} && "
            f"rm {LOG_CLEANUP_PROCESS_LOCK_FILE}"
        ),
        env={
            'BASE_LOG_FOLDER': BASE_LOG_FOLDER,
            'MAX_LOG_AGE_IN_DAYS': str(MAX_LOG_AGE_IN_DAYS),
            'SLEEP_TIME': str(SLEEP_TIME)
        }
    )

    # Define dependencies
    start >> log_cleanup_worker_num_1_dir_0