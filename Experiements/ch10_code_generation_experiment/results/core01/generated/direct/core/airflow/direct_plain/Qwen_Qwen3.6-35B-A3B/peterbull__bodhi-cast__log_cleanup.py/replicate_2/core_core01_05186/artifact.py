from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="airflow-log-cleanup",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    description="Periodically clean out task logs to prevent them from growing too large",
    tags=["infrastructure_maintenance", "log_cleanup"],
) as dag:

    def initialize_cleanup():
        """Initialize the log cleanup workflow."""
        print("Initializing log cleanup workflow...")

    start = PythonOperator(
        task_id="start",
        python_callable=initialize_cleanup,
    )

    log_cleanup_worker = BashOperator(
        task_id="log_cleanup_worker_num_1_dir_0",
        bash_command="""
            LOCK_FILE="/tmp/LOG_CLEANUP_PROCESS_LOCK_FILE"
            if [ -f "$LOCK_FILE" ]; then
                echo "Lock file exists. Exiting to prevent concurrent runs."
                exit 1
            fi
            touch "$LOCK_FILE"
            
            DIR="${BASE_LOG_FOLDER:-/opt/airflow/logs}"
            echo "Starting log cleanup in $DIR..."
            find "$DIR" -type f -mtime +{{ params.max_log_age_days }} -delete 2>/dev/null || true
            sleep {{ params.sleep_time }}
            
            rm -f "$LOCK_FILE"
            echo "Log cleanup completed successfully."
        """,
        params={
            "max_log_age_days": 30,
            "sleep_time": 3,
        },
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    start >> log_cleanup_worker