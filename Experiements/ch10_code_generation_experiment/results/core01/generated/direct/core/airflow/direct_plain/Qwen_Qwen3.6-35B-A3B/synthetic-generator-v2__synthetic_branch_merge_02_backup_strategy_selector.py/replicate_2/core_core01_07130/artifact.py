from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="backup_strategy_selector",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["database_maintenance", "backup"],
) as dag:

    start_backup_process = EmptyOperator(
        task_id="start_backup_process",
    )

    def determine_backup_strategy(**kwargs):
        execution_date = kwargs["execution_date"]
        # Saturday is weekday 5
        if execution_date.weekday() == 5:
            return "full_backup_task"
        return "incremental_backup_task"

    date_check_task = BranchPythonOperator(
        task_id="date_check_task",
        python_callable=determine_backup_strategy,
    )

    full_backup_task = BashOperator(
        task_id="full_backup_task",
        bash_command='echo "Executing full database backup..." && sleep 1',
    )

    incremental_backup_task = BashOperator(
        task_id="incremental_backup_task",
        bash_command='echo "Executing incremental database backup..." && sleep 1',
    )

    verify_backup_task = BashOperator(
        task_id="verify_backup_task",
        bash_command='echo "Verifying backup integrity and completeness..." && sleep 1',
    )

    backup_complete = EmptyOperator(
        task_id="backup_complete",
    )

    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete