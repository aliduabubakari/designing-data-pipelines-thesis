from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.trigger_rule import TriggerRule

with DAG(
    dag_id="backup_strategy_selector",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    tags=["database_maintenance", "backup"],
    default_args={
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=5),
    },
    description="Determine whether to run a full or incremental database backup, verify the resulting backup, and finalize the maintenance workflow.",
) as dag:
    
    start_backup_process = DummyOperator(
        task_id="start_backup_process",
    )

    def determine_backup_strategy(**kwargs):
        """Determine backup strategy based on day of week."""
        execution_date = kwargs["ds"]
        day_of_week = pendulum.parse(execution_date).day_of_week
        # Saturday (day 5) -> full backup, weekdays -> incremental backup
        if day_of_week == 5:
            return "full_backup_task"
        else:
            return "incremental_backup_task"

    date_check_task = BranchPythonOperator(
        task_id="date_check_task",
        python_callable=determine_backup_strategy,
    )

    full_backup_task = BashOperator(
        task_id="full_backup_task",
        bash_command="echo 'Performing full database backup' && "
                     "pg_dump protected_db > /backups/full_backup_{{ ds }}.sql",
    )

    incremental_backup_task = BashOperator(
        task_id="incremental_backup_task",
        bash_command="echo 'Performing incremental database backup' && "
                     "pg_dump protected_db --incremental > /backups/incremental_backup_{{ ds }}.sql",
    )

    verify_backup_task = BashOperator(
        task_id="verify_backup_task",
        bash_command="echo 'Verifying backup integrity' && "
                     "ls -la /backups/*_{{ ds }}.sql && "
                     "echo 'Backup verification complete' > /tmp/verification_{{ ds }}.log",
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    backup_complete = DummyOperator(
        task_id="backup_complete",
    )

    # Define task dependencies
    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete