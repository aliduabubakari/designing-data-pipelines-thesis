"""
Pipeline ID: peterbull__bodhi-cast__log_cleanup.py
Name: airflow-log-cleanup
Purpose: Periodically clean out task logs to prevent them from growing too large.
"""

import os
from datetime import timedelta, datetime

from airflow import DAG
from airflow.configuration import conf
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Retrieve Airflow log directory from configuration
BASE_LOG_FOLDER = conf.get('logging', 'BASE_LOG_FOLDER')
# Define lock file path
LOG_CLEANUP_PROCESS_LOCK_FILE = os.path.join(BASE_LOG_FOLDER, "log_cleanup.lock")

# Default arguments for DAG tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='airflow-log-cleanup',
    default_args=default_args,
    description='Maintenance workflow for log cleanup with parallel execution for multiple workers',
    schedule_interval='@daily',
    catchup=False,
    start_date=days_ago(1),
    tags=['infrastructure_maintenance'],
) as dag:

    # Task: start
    # Objective: Initialize the log cleanup workflow
    start_task = PythonOperator(
        task_id='start',
        python_callable=lambda: "Starting log cleanup",
        retries=0,  # Override default retries for this task
    )

    # Task: log_cleanup_worker_num_1_dir_0
    # Objective: Clean up old log files from the specified directory
    # Mechanism: shell_command
    cleanup_task = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=(
            "find {{ params.directory }} -type f -mtime +{{ var.value.maxLogAgeInDays | default(30) }} -delete "
            "&& sleep {{ params.sleep_time }} "
            "&& touch {{ params.lock_file }}"
        ),
        params={
            'directory': BASE_LOG_FOLDER,
            'sleep_time': 3,
            'lock_file': LOG_CLEANUP_PROCESS_LOCK_FILE,
        },
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    # Define dependencies
    start_task >> cleanup_task