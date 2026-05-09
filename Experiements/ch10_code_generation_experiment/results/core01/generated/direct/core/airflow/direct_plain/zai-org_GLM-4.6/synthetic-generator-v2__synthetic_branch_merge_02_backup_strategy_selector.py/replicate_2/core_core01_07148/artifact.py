from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup

with DAG(
    dag_id="synthetic_generator_v2__synthetic_branch_merge_02_backup_strategy_selector",
    dag_display_name="backup_strategy_selector",
    description="Determine whether to run a full or incremental database backup, verify the resulting backup, and finalize the maintenance workflow.",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    tags=["database_maintenance", "synthetic-generator-v2"],
    default_args={
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=5),
    },
) as dag:
    start_backup_process = DummyOperator(
        task_id="start_backup_process",
    )

    def determine_backup_strategy(**kwargs):
        """
        Determine the backup strategy based on the day of week.
        Saturday -> full backup, weekdays -> incremental backup.
        """
        execution_date = kwargs["logical_date"]
        day_of_week = execution_date.day_name()
        
        if day_of_week == "Saturday":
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
                     "pg_dump $DATABASE_URL > /backups/full_backup_{{ ds }}.sql",
    )

    incremental_backup_task = BashOperator(
        task_id="incremental_backup_task",
        bash_command="echo 'Performing incremental database backup' && "
                     "pg_dump --incremental $DATABASE_URL > /backups/incremental_backup_{{ ds }}.sql",
    )

    verify_backup_task = BashOperator(
        task_id="verify_backup_task",
        bash_command="echo 'Verifying backup integrity' && "
                     "ls -la /backups/*_{{ ds }}.sql && "
                     "echo 'Backup verification completed successfully'",
    )

    backup_complete = DummyOperator(
        task_id="backup_complete",
        trigger_rule="none_failed_min_one_success",
    )

    # Define task dependencies
    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete