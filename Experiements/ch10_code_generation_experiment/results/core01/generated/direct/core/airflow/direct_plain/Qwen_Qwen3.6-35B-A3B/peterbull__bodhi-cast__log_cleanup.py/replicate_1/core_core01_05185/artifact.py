from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

def initialize_workflow():
    print("Initializing log cleanup workflow...")

with DAG(
    dag_id="airflow-log-cleanup",
    schedule_interval="@daily",
    catchup=False,
    default_args={
        "owner": "airflow",
        "start_date": datetime(2023, 1, 1),
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    description="Periodically clean out task logs to prevent them from growing too large",
    tags=["infrastructure_maintenance"],
) as dag:

    start_task = PythonOperator(
        task_id="start",
        python_callable=initialize_workflow,
    )

    cleanup_task = BashOperator(
        task_id="log_cleanup_worker_num_1_dir_0",
        bash_command="""
            LOCK_FILE="/tmp/log_cleanup_process.lock"
            BASE_LOG_DIR="${BASE_LOG_FOLDER:-/opt/airflow/logs}"
            MAX_AGE_DAYS="${MAX_LOG_AGE_DAYS:-7}"
            SLEEP_TIME=3

            touch "$LOCK_FILE"
            find "$BASE_LOG_DIR" -type f -mtime +"$MAX_AGE_DAYS" -delete
            sleep "$SLEEP_TIME"
            rm -f "$LOCK_FILE"
        """,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    start_task >> cleanup_task