from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.shell import ShellOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2023, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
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
        print("Initializing log cleanup workflow")

    start = PythonOperator(
        task_id="start",
        python_callable=initialize_cleanup,
    )

    log_cleanup_task = ShellOperator(
        task_id="log_cleanup_worker_num_1_dir_0",
        command=(
            "touch ${LOCK_FILE} && "
            "find ${DIR} -type f -name '*.log' -mtime +${MAX_AGE} -delete && "
            "sleep ${SLEEP}"
        ),
        env={
            "DIR": os.environ.get("BASE_LOG_FOLDER", "/opt/airflow/logs"),
            "MAX_AGE": "7",
            "SLEEP": "3",
            "LOCK_FILE": "/tmp/log_cleanup.lock",
        },
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    start >> log_cleanup_task