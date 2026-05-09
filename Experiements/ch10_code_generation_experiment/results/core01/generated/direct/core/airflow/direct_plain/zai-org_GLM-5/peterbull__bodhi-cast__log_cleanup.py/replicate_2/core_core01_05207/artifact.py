"""
Airflow DAG: airflow-log-cleanup
Purpose: Periodically clean out task logs to prevent them from growing too large
Pipeline ID: peterbull__bodhi-cast__log_cleanup.py
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='airflow-log-cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['infrastructure_maintenance', 'log_cleanup'],
) as dag:

    # Step 1: start - Initialize the log cleanup workflow
    start = EmptyOperator(
        task_id='start',
    )

    # Configuration parameters from Airflow Variables
    max_log_age_days = Variable.get('maxLogAgeInDays', default_var=30)
    base_log_folder = Variable.get('BASE_LOG_FOLDER', default_var='/opt/airflow/logs')
    sleep_time = 3
    lock_file_path = '/tmp/log_cleanup_process.lock'

    # Step 2: log_cleanup_worker_num_1_dir_0 - Clean up old log files from the specified directory
    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command=f'''
        set -e

        LOCK_FILE="{lock_file_path}"
        BASE_LOG_FOLDER="{base_log_folder}"
        MAX_LOG_AGE_DAYS={max_log_age_days}
        SLEEP_TIME={sleep_time}

        # Check for existing lock file to prevent concurrent cleanup processes
        if [ -f "$LOCK_FILE" ]; then
            echo "Lock file exists at $LOCK_FILE. Another cleanup process may be running."
            exit 1
        fi

        # Create lock file
        echo $$ > "$LOCK_FILE"
        echo "Created lock file: $LOCK_FILE"

        # Sleep for coordination between workers
        sleep $SLEEP_TIME

        # Clean up log files older than MAX_LOG_AGE_DAYS days
        echo "Cleaning logs older than $MAX_LOG_AGE_DAYS days from $BASE_LOG_FOLDER"

        # Remove old log files
        find "$BASE_LOG_FOLDER" -type f -name "*.log" -mtime +$MAX_LOG_AGE_DAYS -delete 2>/dev/null || true
        find "$BASE_LOG_FOLDER" -type f -name "*.log.*" -mtime +$MAX_LOG_AGE_DAYS -delete 2>/dev/null || true

        # Remove empty directories
        find "$BASE_LOG_FOLDER" -type d -empty -delete 2>/dev/null || true

        # Remove lock file after completion
        rm -f "$LOCK_FILE"
        echo "Removed lock file: $LOCK_FILE"

        echo "Log cleanup completed successfully"
        ''',
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    # Define task dependencies: start -> log_cleanup_worker_num_1_dir_0
    start >> log_cleanup_worker_num_1_dir_0