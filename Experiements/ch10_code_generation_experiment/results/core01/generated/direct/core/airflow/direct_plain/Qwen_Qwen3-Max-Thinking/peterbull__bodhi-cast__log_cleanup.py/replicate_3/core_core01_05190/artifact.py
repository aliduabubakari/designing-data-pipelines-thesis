from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator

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
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['infrastructure_maintenance'],
) as dag:

    start = DummyOperator(task_id='start')

    # Determine base log folder from Airflow config or environment
    base_log_folder = os.getenv('AIRFLOW__LOGGING__BASE_LOG_FOLDER', '/opt/airflow/logs')
    max_log_age_in_days = 30  # Default value; can be parameterized via Airflow Variables if needed
    sleep_time = 3

    # Construct the shell command to clean logs
    # This command finds log directories older than max_log_age_in_days and removes them
    # It also creates a lock file during execution to prevent concurrent runs
    lock_file = os.path.join(base_log_folder, 'airflow_log_cleanup.lock')

    cleanup_command = f"""
    if [ -f {lock_file} ]; then
        echo "Lock file exists, exiting."
        exit 1
    fi
    touch {lock_file}
    find {base_log_folder} -type d -name "*/" -mtime +{max_log_age_in_days} -exec rm -rf {{}} + 2>/dev/null || true
    find {base_log_folder} -type f -name "*.log" -mtime +{max_log_age_in_days} -delete 2>/dev/null || true
    sleep {sleep_time}
    rm -f {lock_file}
    """

    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=cleanup_command,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    start >> log_cleanup_worker_num_1_dir_0