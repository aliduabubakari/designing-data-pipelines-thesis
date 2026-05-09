from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def date_check_task(**context):
    execution_date = context['execution_date']
    # In Airflow, execution_date is a pendulum.DateTime, which has weekday()
    # Monday is 0, Sunday is 6 → Saturday is 5
    if execution_date.weekday() == 5:  # Saturday
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'

with DAG(
    'backup_strategy_selector',
    default_args=default_args,
    description='Determine whether to run a full or incremental database backup, verify the resulting backup, and finalize the maintenance workflow.',
    schedule_interval='@daily',
    catchup=False,
    tags=['database_maintenance'],
) as dag:

    start_backup_process = DummyOperator(
        task_id='start_backup_process'
    )

    date_check = PythonOperator(
        task_id='date_check_task',
        python_callable=date_check_task,
    )

    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Running full database backup..." && exit 0',
    )

    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Running incremental database backup..." && exit 0',
    )

    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup integrity..." && exit 0',
    )

    backup_complete = DummyOperator(
        task_id='backup_complete'
    )

    # Set dependencies
    start_backup_process >> date_check
    date_check >> [full_backup_task, incremental_backup_task]
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete