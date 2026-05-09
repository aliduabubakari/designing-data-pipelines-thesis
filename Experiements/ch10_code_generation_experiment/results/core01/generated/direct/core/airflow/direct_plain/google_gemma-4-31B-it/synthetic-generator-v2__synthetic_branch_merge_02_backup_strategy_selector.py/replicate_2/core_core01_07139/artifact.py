from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta

# Default arguments as per pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def determine_backup_strategy(**kwargs):
    """
    Logic to determine backup strategy based on day of week.
    Saturday -> full_backup_task
    Weekday -> incremental_backup_task
    """
    # Use execution_date from context
    execution_date = kwargs.get('execution_date')
    # weekday() returns 0 for Monday, 5 for Saturday, 6 for Sunday
    day_of_week = execution_date.weekday()
    
    if day_of_week == 5:  # Saturday
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_02_backup_strategy_selector',
    name='backup_strategy_selector',
    default_args=default_args,
    description='Determine whether to run a full or incremental database backup',
    schedule_interval='@daily',
    catchup=False,
    tags=['database_maintenance'],
) as dag:

    # 1. start_backup_process - Orchestration marker
    start_backup_process = EmptyOperator(
        task_id='start_backup_process'
    )

    # 2. date_check_task - Branching logic
    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=determine_backup_strategy,
        provide_context=True
    )

    # 3. full_backup_task - Shell command for full backup
    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Performing full database backup..." && touch /tmp/backup_file',
        # In a real scenario, this would be a call to a db dump utility
    )

    # 4. incremental_backup_task - Shell command for incremental backup
    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Performing incremental database backup..." && touch /tmp/backup_file',
        # In a real scenario, this would be a call to a db log backup utility
    )

    # 5. verify_backup_task - Verify integrity
    # trigger_rule='none_failed_min_one_success' ensures it runs regardless of which branch was taken
    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup file integrity..." && ls /tmp/backup_file',
        trigger_rule='none_failed_min_one_success'
    )

    # 6. backup_complete - Finalization marker
    backup_complete = EmptyOperator(
        task_id='backup_complete'
    )

    # Define Dependencies
    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete