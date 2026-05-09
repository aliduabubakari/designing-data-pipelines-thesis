from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def determine_backup_strategy(**kwargs):
    execution_date = kwargs['execution_date']
    day_of_week = execution_date.weekday()
    if day_of_week == 5:  # Saturday
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'

with DAG(
    'backup_strategy_selector',
    default_args=default_args,
    description='Determine full or incremental database backup based on day of week',
    schedule_interval='@daily',
    catchup=False,
    start_date=datetime(2024, 1, 1),
) as dag:

    start_backup_process = DummyOperator(
        task_id='start_backup_process'
    )

    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=determine_backup_strategy,
        provide_context=True,
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Running full backup"',
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Running incremental backup"',
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup integrity"',
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    backup_complete = DummyOperator(
        task_id='backup_complete'
    )

    start_backup_process >> date_check_task
    date_check_task >> full_backup_task
    date_check_task >> incremental_backup_task
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete