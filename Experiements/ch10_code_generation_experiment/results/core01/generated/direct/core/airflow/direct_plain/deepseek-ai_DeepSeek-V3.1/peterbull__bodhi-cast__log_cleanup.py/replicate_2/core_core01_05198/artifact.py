from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='peterbull__bodhi-cast__log_cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['infrastructure_maintenance'],
) as dag:

    start = EmptyOperator(
        task_id='start',
    )

    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command="""
            lock_file="{{ params.lock_file }}"
            if [ -f "$lock_file" ]; then
                echo "Cleanup process already running. Exiting."
                exit 0
            fi
            touch "$lock_file"
            find {{ params.directory }} -name "*.log" -type f -mtime +{{ params.max_log_age }} -delete
            rm -f "$lock_file"
        """,
        params={
            'directory': '{{ conf.get("logging", "BASE_LOG_FOLDER") }}',
            'max_log_age': '{{ var.json.get("log_cleanup_config", {}).get("maxLogAgeInDays", 30) }}',
            'sleep_time': 3,
            'lock_file': '{{ var.json.get("log_cleanup_config", {}).get("LOG_CLEANUP_PROCESS_LOCK_FILE", "/tmp/airflow_log_cleanup.lock") }}'
        },
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    start >> log_cleanup_worker_num_1_dir_0