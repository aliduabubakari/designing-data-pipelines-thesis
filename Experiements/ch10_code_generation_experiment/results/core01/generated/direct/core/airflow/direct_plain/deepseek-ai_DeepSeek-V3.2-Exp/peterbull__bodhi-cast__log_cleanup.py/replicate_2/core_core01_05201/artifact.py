import json
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.exceptions import AirflowSkipException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=1),
}

def create_lock_file():
    lock_file_path = os.getenv('LOG_CLEANUP_PROCESS_LOCK_FILE', '/tmp/log_cleanup.lock')
    try:
        with open(lock_file_path, 'w') as f:
            f.write(str(datetime.now()))
    except Exception as e:
        raise Exception(f"Failed to create lock file: {e}")

def check_lock_file():
    lock_file_path = os.getenv('LOG_CLEANUP_PROCESS_LOCK_FILE', '/tmp/log_cleanup.lock')
    if os.path.exists(lock_file_path):
        raise AirflowSkipException("Lock file exists, skipping cleanup.")

def remove_lock_file():
    lock_file_path = os.getenv('LOG_CLEANUP_PROCESS_LOCK_FILE', '/tmp/log_cleanup.lock')
    try:
        if os.path.exists(lock_file_path):
            os.remove(lock_file_path)
    except Exception as e:
        print(f"Warning: Failed to remove lock file: {e}")

with DAG(
    dag_id='peterbull__bodhi-cast__log_cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['infrastructure_maintenance'],
) as dag:

    start = PythonOperator(
        task_id='start',
        python_callable=lambda: print("Starting log cleanup workflow"),
    )

    check_lock = PythonOperator(
        task_id='check_lock_file',
        python_callable=check_lock_file,
    )

    create_lock = PythonOperator(
        task_id='create_lock_file',
        python_callable=create_lock_file,
    )

    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command="""
            set -e
            BASE_LOG_FOLDER="{{ dag_run.conf.get('BASE_LOG_FOLDER', '/opt/airflow/logs') }}"
            maxLogAgeInDays="{{ dag_run.conf.get('maxLogAgeInDays', 30) }}"
            directory="{{ dag_run.conf.get('directory', '$BASE_LOG_FOLDER') }}"
            sleep_time="{{ dag_run.conf.get('sleep_time', 3) }}"
            echo "Cleaning logs older than $maxLogAgeInDays days in directory: $directory"
            find "$directory" -type f -name "*.log" -mtime +$maxLogAgeInDays -delete
            sleep $sleep_time
            echo "Log cleanup completed."
        """,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    remove_lock = PythonOperator(
        task_id='remove_lock_file',
        python_callable=remove_lock_file,
        trigger_rule='all_done',
    )

    start >> check_lock >> create_lock >> log_cleanup_worker_num_1_dir_0 >> remove_lock