"""
Airflow DAG: airflow-log-cleanup
Purpose: Periodically clean out task logs to prevent them from growing too large
Pipeline ID: peterbull__bodhi-cast__log_cleanup.py
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.configuration import conf
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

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
try:
    BASE_LOG_FOLDER = conf.get('logging', 'base_log_folder')
except Exception:
    BASE_LOG_FOLDER = '/opt/airflow/logs'

# Maximum log age in days (configurable)
MAX_LOG_AGE_DAYS = 30

# Define the DAG
with DAG(
    dag_id='airflow-log-cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['infrastructure_maintenance', 'maintenance', 'log_cleanup'],
) as dag:

    # Start task - Initialize the log cleanup workflow
    start = EmptyOperator(
        task_id='start',
    )

    # Log cleanup task for worker 1, directory 0
    # Clean up old log files from the specified directory
    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=f'''
        set -e

        # Lock file to prevent multiple cleanup processes from running simultaneously
        LOCK_FILE="/tmp/LOG_CLEANUP_PROCESS_LOCK_FILE"

        # Check if lock file exists
        if [ -f "$LOCK_FILE" ]; then
            echo "Another log cleanup process is running. Exiting."
            exit 0
        fi

        # Create lock file
        touch "$LOCK_FILE"

        # Configuration
        MAX_LOG_AGE_DAYS={MAX_LOG_AGE_DAYS}
        LOG_DIR="{BASE_LOG_FOLDER}"
        SLEEP_TIME=3

        echo "Starting log cleanup for $LOG_DIR"
        echo "Removing files older than $MAX_LOG_AGE_DAYS days"

        # Check if log directory exists
        if [ -d "$LOG_DIR" ]; then
            # Find and delete old log files
            find "$LOG_DIR" -type f -name "*.log" -mtime +$MAX_LOG_AGE_DAYS -delete 2>/dev/null || true

            # Also clean up empty directories
            find "$LOG_DIR" -type d -empty -delete 2>/dev/null || true

            echo "Log cleanup completed successfully"
        else
            echo "Log directory $LOG_DIR does not exist. Skipping cleanup."
        fi

        # Sleep to prevent rapid execution
        sleep $SLEEP_TIME

        # Remove lock file
        rm -f "$LOCK_FILE"
        ''',
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    # Set up dependencies: start -> log_cleanup_worker_num_1_dir_0
    start >> log_cleanup_worker_num_1_dir_0