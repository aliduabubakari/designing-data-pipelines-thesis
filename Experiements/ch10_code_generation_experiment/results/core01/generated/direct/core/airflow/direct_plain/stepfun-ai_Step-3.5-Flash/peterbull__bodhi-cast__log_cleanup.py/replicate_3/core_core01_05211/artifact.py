from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from airflow.configuration import conf
import os
from datetime import timedelta

# Get Airflow base log folder from configuration
BASE_LOG_FOLDER = conf.get('logging', 'BASE_LOG_FOLDER')

# Define lock file path
LOCK_FILE = os.path.join(BASE_LOG_FOLDER, 'LOG_CLEANUP_PROCESS_LOCK_FILE')

# Default arguments for the DAG
default_args = {
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    'peterbull__bodhi-cast__log_cleanup',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    start_date=days_ago(1),
    tags=['infrastructure_maintenance', 'log_cleanup'],
    description='Maintenance workflow for periodic log cleanup with parallel execution',
) as dag:

    # Start task - initializes the log cleanup workflow
    start = DummyOperator(
        task_id='start',
    )

    # Log cleanup worker task - cleans up old log files from the specified directory
    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command="""
        # Create lock file to prevent multiple simultaneous cleanup processes
        touch "{{ params.lock_file }}"
        
        # Clean up old log files (older than max_log_age_in_days) from the directory
        find "{{ params.directory }}" -type f -name "*.log" -mtime +{{ params.max_log_age_in_days }} -delete
        
        # Sleep for specified time (simulates work/prevents rapid successive runs)
        sleep {{ params.sleep_time }}
        
        # Note: Lock file remains as marker that cleanup completed
        """,
        params={
            'lock_file': LOCK_FILE,
            'directory': BASE_LOG_FOLDER,
            'max_log_age_in_days': 7,  # Default: clean logs older than 7 days
            'sleep_time': 3,
        },
    )

    # Define dependencies
    start >> log_cleanup_worker_num_1_dir_0