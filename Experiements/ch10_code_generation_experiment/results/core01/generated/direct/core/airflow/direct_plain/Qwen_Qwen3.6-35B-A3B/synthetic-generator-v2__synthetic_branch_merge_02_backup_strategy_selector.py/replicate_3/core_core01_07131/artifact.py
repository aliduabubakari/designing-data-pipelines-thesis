from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

def log_start():
    print("Initializing backup workflow...")

def check_day_of_week(**context):
    execution_date = context['execution_date']
    # Saturday is weekday 5
    if execution_date.weekday() == 5:
        return 'full_backup_task'
    return 'incremental_backup_task'

def log_complete():
    print("Finalizing backup workflow...")

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'schedule_interval': '@daily',
    'catchup': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='backup_strategy_selector',
    default_args=default_args,
    description='Determine whether to run a full or incremental database backup, verify the resulting backup, and finalize the maintenance workflow.',
    tags=['database_maintenance', 'backup'],
) as dag:

    start_task = PythonOperator(
        task_id='start_backup_process',
        python_callable=log_start,
    )

    date_check = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=check_day_of_week,
    )

    full_backup = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Executing full database backup..." && echo "Full backup completed successfully."',
    )

    inc_backup = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Executing incremental database backup..." && echo "Incremental backup completed successfully."',
    )

    verify_backup = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup integrity and completeness..." && echo "Verification passed."',
    )

    complete_task = PythonOperator(
        task_id='backup_complete',
        python_callable=log_complete,
    )

    start_task >> date_check
    date_check >> [full_backup, inc_backup]
    full_backup >> verify_backup
    inc_backup >> verify_backup
    verify_backup >> complete_task