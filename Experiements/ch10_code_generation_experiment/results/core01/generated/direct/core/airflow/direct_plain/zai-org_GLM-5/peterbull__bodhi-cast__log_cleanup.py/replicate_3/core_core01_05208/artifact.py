"""
Airflow Log Cleanup DAG

Pipeline ID: peterbull__bodhi-cast__log_cleanup.py
Name: airflow-log-cleanup
Purpose: Periodically clean out task logs to prevent them from growing too large
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.configuration import conf

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# Get the base log folder from Airflow configuration
BASE_LOG_FOLDER = conf.get('logging', 'base_log_folder')

# Maximum log age in days (configurable)
MAX_LOG_AGE_IN_DAYS = 30

# Lock file path to prevent concurrent cleanup processes
LOG_CLEANUP_PROCESS_LOCK_FILE = '/tmp/airflow_log_cleanup.lock'

with DAG(
    dag_id='airflow-log-cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['infrastructure_maintenance', 'maintenance', 'cleanup'],
) as dag:

    # Start task - Initialize the log cleanup workflow
    start = EmptyOperator(
        task_id='start',
    )

    # Log cleanup worker - cleans up old log files from the specified directory
    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=f'''
        set -e

        LOCK_FILE="{LOG_CLEANUP_PROCESS_LOCK_FILE}"
        LOG_DIR="{BASE_LOG_FOLDER}"
        MAX_AGE_DAYS="{MAX_LOG_AGE_IN_DAYS}"
        SLEEP_TIME="3"

        echo "Starting log cleanup for directory: $LOG_DIR"
        echo "Maximum log age: $MAX_AGE_DAYS days"

        # Create lock file to prevent multiple cleanup processes
        if [ -f "$LOCK_FILE" ]; then
            echo "Lock file exists. Another cleanup process may be running."
            echo "Checking for stale lock file..."
            # If lock file is older than 1 hour, remove it
            if [ $(find "$LOCK_FILE" -mmin +60 2>/dev/null | wc -l) -gt 0 ]; then
                echo "Removing stale lock file."
                rm -f "$LOCK_FILE"
            else
                echo "Active cleanup process detected. Exiting."
                exit 0
            fi
        fi

        # Create lock file
        touch "$LOCK_FILE"

        # Brief sleep to handle any race conditions
        sleep "$SLEEP_TIME"

        # Clean up old log files
        echo "Removing log files older than $MAX_AGE_DAYS days..."
        find "$LOG_DIR" -type f -name "*.log" -mtime +"$MAX_AGE_DAYS" -delete 2>/dev/null || true

        # Remove empty directories
        echo "Removing empty directories..."
        find "$LOG_DIR" -type d -empty -delete 2>/dev/null || true

        # Remove lock file
        rm -f "$LOCK_FILE"

        echo "Log cleanup completed successfully."
        ''',
    )

    # Define task dependencies
    start >> log_cleanup_worker_num_1_dir_0