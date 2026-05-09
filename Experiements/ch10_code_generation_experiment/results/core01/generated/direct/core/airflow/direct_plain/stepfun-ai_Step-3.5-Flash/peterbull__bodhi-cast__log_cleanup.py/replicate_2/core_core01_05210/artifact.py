from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.bash import BashOperator
from airflow.configuration import conf
from datetime import datetime, timedelta
import os

# Get Airflow's base log folder from configuration
BASE_LOG_FOLDER = conf.get('logging', 'BASE_LOG_FOLDER')

# Define lock file path (in same directory as logs)
LOG_CLEANUP_PROCESS_LOCK_FILE = os.path.join(BASE_LOG_FOLDER, 'log_cleanup.lock')

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    'peterbull__bodhi-cast__log_cleanup',
    default_args=default_args,
    description='airflow-log-cleanup',
    schedule_interval='@daily',
    catchup=False,
    tags=['infrastructure_maintenance'],
) as dag:

    start = DummyOperator(
        task_id='start',
    )

    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command="""
        # Lock file to prevent concurrent cleanup processes
        LOCK_FILE="{{ params.lock_file }}"
        LOG_DIR="{{ params.directory }}"
        MAX_AGE="{{ params.maxLogAgeInDays }}"
        SLEEP_TIME="{{ params.sleep_time }}"
        
        # Check if another cleanup process is already running
        if [ -f "$LOCK_FILE" ]; then
            echo "Another cleanup process is running (lock file exists). Exiting."
            exit 0
        fi
        
        # Create lock file
        touch "$LOCK_FILE"
        
        # Ensure lock file is removed on exit (success or failure)
        trap "rm -f $LOCK_FILE" EXIT
        
        # Clean up old log files
        echo "Cleaning up log files in $LOG_DIR older than $MAX_AGE days"
        find "$LOG_DIR" -type f -name "*.log" -mtime +$MAX_AGE -delete
        
        # Sleep for specified time (simulate work/cooldown)
        sleep $SLEEP_TIME
        
        echo "Log cleanup completed"
        """,
        params={
            'lock_file': LOG_CLEANUP_PROCESS_LOCK_FILE,
            'directory': BASE_LOG_FOLDER,
            'maxLogAgeInDays': 7,  # Default: keep logs for 7 days
            'sleep_time': 3,
        },
    )

    start >> log_cleanup_worker_num_1_dir_0