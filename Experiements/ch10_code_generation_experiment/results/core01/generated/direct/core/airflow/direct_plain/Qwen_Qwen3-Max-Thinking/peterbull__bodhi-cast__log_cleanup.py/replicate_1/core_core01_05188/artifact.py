from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.bash import BashOperator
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
dag = DAG(
    'airflow-log-cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    catchup=False,
    start_date=days_ago(1),
    tags=['infrastructure_maintenance'],
)

# Determine base log folder from Airflow config or environment
BASE_LOG_FOLDER = os.getenv('AIRFLOW__LOGGING__BASE_LOG_FOLDER', '/opt/airflow/logs')
MAX_LOG_AGE_IN_DAYS = 30  # Default value; can be adjusted via Airflow Variables if needed
SLEEP_TIME = 3

# Lock file path
LOCK_FILE = os.path.join(BASE_LOG_FOLDER, '.log_cleanup.lock')

# Shell command to clean logs
# - Skip if lock file exists
# - Create lock file
# - Find and delete log files older than MAX_LOG_AGE_IN_DAYS
# - Remove lock file
log_cleanup_command = f"""
if [ -f {LOCK_FILE} ]; then
    echo "Lock file exists. Exiting."
    exit 0
fi
echo "Creating lock file: {LOCK_FILE}"
touch {LOCK_FILE}
find {BASE_LOG_FOLDER} -type f -name "*.log" -mtime +{MAX_LOG_AGE_IN_DAYS} -delete
sleep {SLEEP_TIME}
echo "Removing lock file: {LOCK_FILE}"
rm -f {LOCK_FILE}
"""

log_cleanup_worker_num_1_dir_0 = BashOperator(
    task_id='log_cleanup_worker_num_1_dir_0',
    bash_command=log_cleanup_command,
    dag=dag,
)

# Set task dependencies
log_cleanup_worker_num_1_dir_0  # start is implicit in Airflow; first task runs immediately