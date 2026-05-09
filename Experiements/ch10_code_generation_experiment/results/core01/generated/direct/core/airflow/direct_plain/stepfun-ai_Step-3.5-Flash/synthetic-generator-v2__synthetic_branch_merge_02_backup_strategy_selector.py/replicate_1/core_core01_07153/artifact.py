from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def choose_backup_strategy(**context):
    execution_date = context['execution_date']
    if execution_date.weekday() == 5:  # Saturday (0=Monday, 5=Saturday)
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'

with DAG(
    'backup_strategy_selector',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['database_maintenance', 'branch_merge']
) as dag:

    start_backup_process = DummyOperator(
        task_id='start_backup_process'
    )

    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=choose_backup_strategy,
        provide_context=True
    )

    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Performing full database backup"; pg_dump -Fc database > /backups/full_$(date +%Y%m%d).dump',
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Performing incremental database backup"; pg_dump -Fc --since="1 day ago" database > /backups/incremental_$(date +%Y%m%d).dump',
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup integrity"; pg_restore -l /backups/{{ ti.xcom_pull(task_ids=ti.xcom_pull(task_ids="date_check_task")) }} > /dev/null',
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    backup_complete = DummyOperator(
        task_id='backup_complete'
    )

    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete