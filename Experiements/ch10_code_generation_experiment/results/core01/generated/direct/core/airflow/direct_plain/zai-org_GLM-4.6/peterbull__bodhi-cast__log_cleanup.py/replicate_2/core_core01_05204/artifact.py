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
    "start_date": datetime(2024, 1, 1),
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="peterbull__bodhi-cast__log_cleanup",
    dag_display_name="airflow-log-cleanup",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["infrastructure_maintenance", "maintenance"],
    doc_md="""
    ### Airflow Log Cleanup Pipeline
    
    Periodically clean out task logs to prevent them from growing too large.
    
    This maintenance workflow runs daily to clean old log files from the Airflow log directory.
    It uses a lock file mechanism to prevent multiple cleanup processes from running simultaneously.
    """,
) as dag:
    
    start = DummyOperator(
        task_id="start",
        doc_md="Initialize the log cleanup workflow"
    )

    with TaskGroup(
        group_id="log_cleanup_workers",
        tooltip="Parallel log cleanup workers for different directories"
    ) as log_cleanup_workers:
        
        log_cleanup_worker_num_1_dir_0 = BashOperator(
            task_id="log_cleanup_worker_num_1_dir_0",
            bash_command="""
            # Configuration
            LOCK_FILE="{{ var.value.LOG_CLEANUP_PROCESS_LOCK_FILE | default('/tmp/airflow_log_cleanup.lock') }}"
            BASE_LOG_FOLDER="{{ var.value.BASE_LOG_FOLDER | default('/opt/airflow/logs') }}"
            MAX_LOG_AGE="{{ var.value.maxLogAgeInDays | default('30') }}"
            SLEEP_TIME="{{ params.sleep_time }}"
            
            # Check if lock file exists
            if [ -f "$LOCK_FILE" ]; then
                echo "Log cleanup process is already running (lock file exists: $LOCK_FILE)"
                exit 0
            fi
            
            # Create lock file
            echo "Creating lock file: $LOCK_FILE"
            touch "$LOCK_FILE"
            
            # Function to cleanup on exit
            cleanup() {
                echo "Removing lock file: $LOCK_FILE"
                rm -f "$LOCK_FILE"
            }
            
            # Set trap to ensure lock file is removed on exit
            trap cleanup EXIT
            
            # Sleep if specified
            if [ "$SLEEP_TIME" -gt 0 ]; then
                echo "Sleeping for $SLEEP_TIME seconds before cleanup"
                sleep "$SLEEP_TIME"
            fi
            
            # Clean up old log files
            echo "Cleaning up log files older than $MAX_LOG_AGE days in $BASE_LOG_FOLDER"
            find "$BASE_LOG_FOLDER" -type f -name "*.log" -mtime +$MAX_LOG_AGE -delete
            find "$BASE_LOG_FOLDER" -type d -empty -delete 2>/dev/null || true
            
            echo "Log cleanup completed successfully"
            """,
            params={
                "sleep_time": 3,
                "directory": "{{ var.value.BASE_LOG_FOLDER | default('/opt/airflow/logs') }}"
            },
            retries=1,
            retry_delay=timedelta(minutes=1),
            doc_md="""
            Clean up old log files from the specified directory.
            
            This task:
            - Checks for a process lock file to prevent concurrent executions
            - Creates a lock file before starting cleanup
            - Removes log files older than the configured maximum age
            - Cleans up empty directories
            - Removes the lock file on completion
            """
        )

    start >> log_cleanup_workers