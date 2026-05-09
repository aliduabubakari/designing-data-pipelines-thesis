from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup

with DAG(
    dag_id="peterbull__bodhi-cast__log_cleanup.py",
    dag_display_name="airflow-log-cleanup",
    description="Periodically clean out task logs to prevent them from growing too large",
    schedule_interval="@daily",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    tags=["infrastructure_maintenance", "maintenance"],
    max_active_runs=1,
) as dag:
    
    start = DummyOperator(
        task_id="start",
    )

    with TaskGroup(
        group_id="log_cleanup_workers",
        tooltip="Log cleanup workers for parallel execution",
    ) as log_cleanup_workers:
        
        log_cleanup_worker_num_1_dir_0 = BashOperator(
            task_id="log_cleanup_worker_num_1_dir_0",
            bash_command=(
                "flock -n 200 "
                "&& find {{ params.directory }} -type f -name '*.log' -mtime +{{ params.max_log_age_in_days }} -delete "
                "&& find {{ params.directory }} -type d -empty -delete "
                "&& echo 'Log cleanup completed successfully' "
                "|| echo 'Log cleanup failed or another process is running'"
            ),
            params={
                "directory": "{{ var.value.BASE_LOG_FOLDER or '/opt/airflow/logs' }}",
                "max_log_age_in_days": "{{ var.value.maxLogAgeInDays or 30 }}",
                "sleep_time": 3,
            },
            env={
                "LOG_CLEANUP_PROCESS_LOCK_FILE": "/tmp/airflow_log_cleanup.lock"
            },
            retries=1,
            retry_delay=pendulum.duration(minutes=1),
        )

    start >> log_cleanup_workers