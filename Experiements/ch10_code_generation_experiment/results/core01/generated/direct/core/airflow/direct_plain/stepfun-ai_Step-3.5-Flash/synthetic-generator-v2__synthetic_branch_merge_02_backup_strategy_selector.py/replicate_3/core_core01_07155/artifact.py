from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def determine_backup_strategy(**context):
    execution_date = context['execution_date']
    # Saturday (weekday=5) -> full backup, weekdays (0-4) -> incremental backup
    if execution_date.weekday() == 5:
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'

with DAG(
    'backup_strategy_selector',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['database_maintenance'],
) as dag:

    start_backup_process = DummyOperator(
        task_id='start_backup_process',
    )

    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=determine_backup_strategy,
        provide_context=True,
    )

    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Running full database backup"; /usr/bin/pg_dump -Fc database > /backups/full_{{ ds }}.dump',
    )

    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Running incremental database backup"; /usr/bin/pg_dump -Fc --since="$(date -d yesterday +%Y-%m-%d)" database > /backups/inc_{{ ds }}.dump',
    )

    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup integrity"; test -s {{ ti.xcom_pull(task_ids=("full_backup_task", "incremental_backup_task")) | select("string") | first }} && echo "Backup verified"',
    )

    backup_complete = DummyOperator(
        task_id='backup_complete',
    )

    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete