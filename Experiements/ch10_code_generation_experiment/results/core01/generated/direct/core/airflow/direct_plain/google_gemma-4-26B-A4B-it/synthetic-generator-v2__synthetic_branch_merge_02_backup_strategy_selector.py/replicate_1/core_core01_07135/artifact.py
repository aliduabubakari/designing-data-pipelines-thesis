from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

default_args = {
    'owner': 'database_maintenance',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def determine_backup_strategy(**kwargs):
    """
    Determines whether to run a full or incremental backup based on the day of the week.
    Saturday (5) -> full_backup_task
    Other days -> incremental_backup_task
    """
    # execution_date is provided by Airflow context
    execution_date = kwargs['execution_date']
    day_of_week = execution_date.weekday()
    
    # weekday() returns 0 for Monday, 5 for Saturday, 6 for Sunday
    if day_of_week == 5:
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_02_backup_strategy_selector',
    default_args=default_args,
    description='Determine whether to run a full or incremental database backup, verify the resulting backup, and finalize the maintenance workflow.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['database_maintenance', 'backup'],
) as dag:

    start_backup_process = EmptyOperator(
        task_id='start_backup_process'
    )

    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=determine_backup_strategy,
    )

    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Running full database backup..." && sleep 5 && echo "backup_file_full.bak" > /tmp/backup_file.txt',
    )

    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Running incremental database backup..." && sleep 5 && echo "backup_file_inc.bak" > /tmp/backup_file.txt',
    )

    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup integrity..." && sleep 5 && echo "verification_result: SUCCESS" > /tmp/verification_result.txt',
    )

    backup_complete = EmptyOperator(
        task_id='backup_complete'
    )

    # Define Dependencies
    start_backup_process >> date_check_task
    
    # Branching
    date_check_task >> full_backup_task
    date_check_task >> incremental_backup_task
    
    # Merging
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    
    verify_backup_task >> backup_complete