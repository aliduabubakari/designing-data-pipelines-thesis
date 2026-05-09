import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

def create_log_cleanup_command(directory, max_log_age_in_days, sleep_time):
    return f"""
        lock_file="{directory}/LOG_CLEANUP_PROCESS_LOCK_FILE"
        if [ -f "$lock_file" ]; then
            echo "Cleanup process already running. Exiting."
            exit 0
        fi
        touch "$lock_file"
        find {directory} -name "*.log" -type f -mtime +{max_log_age_in_days} -delete
        sleep {sleep_time}
        rm -f "$lock_file"
    """

with DAG(
    'airflow-log-cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['infrastructure_maintenance'],
) as dag:

    max_log_age_in_days = 30  # Default configuration value
    base_log_folder = os.getenv('AIRFLOW__LOGGING__BASE_LOG_FOLDER', '/opt/airflow/logs')
    sleep_time = 3

    start = PythonOperator(
        task_id='start',
        python_callable=lambda: print("Starting log cleanup workflow"),
    )

    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=create_log_cleanup_command(base_log_folder, max_log_age_in_days, sleep_time),
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    start >> log_cleanup_worker_num_1_dir_0