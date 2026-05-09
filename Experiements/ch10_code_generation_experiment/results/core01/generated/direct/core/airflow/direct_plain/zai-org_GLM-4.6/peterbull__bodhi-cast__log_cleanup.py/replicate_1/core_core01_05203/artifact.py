from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="peterbull__bodhi-cast__log_cleanup",
    dag_display_name="airflow-log-cleanup",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["infrastructure_maintenance", "maintenance"],
    doc_md="""
    ### airflow-log-cleanup
    
    Periodically clean out task logs to prevent them from growing too large.
    
    Maintenance workflow for log cleanup with parallel execution for multiple workers.
    """,
) as dag:
    start = DummyOperator(
        task_id="start",
        doc_md="Initialize the log cleanup workflow",
    )

    with TaskGroup("log_cleanup_workers", tooltip="Log cleanup workers") as log_cleanup_workers:
        # Worker 1 - Directory 0
        log_cleanup_worker_num_1_dir_0 = BashOperator(
            task_id="log_cleanup_worker_num_1_dir_0",
            bash_command="""
            # Create lock file to prevent multiple cleanup processes
            LOCK_FILE="{{ var.value.LOG_CLEANUP_PROCESS_LOCK_FILE or '/tmp/airflow_log_cleanup.lock' }}"
            
            # Check if lock file exists and process is running
            if [ -f "$LOCK_FILE" ]; then
                if kill -0 $(cat "$LOCK_FILE" 2>/dev/null) 2>/dev/null; then
                    echo "Log cleanup process already running with PID $(cat $LOCK_FILE)"
                    exit 1
                else
                    echo "Removing stale lock file"
                    rm -f "$LOCK_FILE"
                fi
            fi
            
            # Create lock file with current PID
            echo $$ > "$LOCK_FILE"
            
            # Set cleanup function to remove lock file on exit
            cleanup() {
                rm -f "$LOCK_FILE"
            }
            trap cleanup EXIT
            
            # Get the log directory from Airflow configuration or use default
            LOG_DIR="{{ var.value.BASE_LOG_FOLDER or '/opt/airflow/logs' }}"
            MAX_AGE="{{ var.value.maxLogAgeInDays or '30' }}"
            SLEEP_TIME="{{ params.sleep_time }}"
            
            echo "Starting log cleanup in directory: $LOG_DIR"
            echo "Removing logs older than $MAX_AGE days"
            echo "Sleep time between operations: $SLEEP_TIME seconds"
            
            # Find and remove old log files
            find "$LOG_DIR" -type f -name "*.log" -mtime +$MAX_AGE -print -delete
            find "$LOG_DIR" -type f -name "*.txt" -mtime +$MAX_AGE -print -delete
            
            # Sleep if specified
            if [ "$SLEEP_TIME" -gt 0 ]; then
                echo "Sleeping for $SLEEP_TIME seconds"
                sleep $SLEEP_TIME
            fi
            
            echo "Log cleanup completed successfully"
            """,
            params={
                "sleep_time": 3,
            },
            doc_md="Clean up old log files from the specified directory",
        )

    start >> log_cleanup_workers