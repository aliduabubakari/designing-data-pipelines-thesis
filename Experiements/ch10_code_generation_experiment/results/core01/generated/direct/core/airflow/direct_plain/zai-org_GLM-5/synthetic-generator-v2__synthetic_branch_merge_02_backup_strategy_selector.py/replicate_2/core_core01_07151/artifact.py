"""
Backup Strategy Selector DAG

Determines whether to run a full or incremental database backup based on day of week,
verifies the resulting backup, and finalizes the maintenance workflow.
- Saturday: Full backup
- Weekdays: Incremental backup
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def determine_backup_strategy(**context):
    """
    Determine backup strategy based on day of week.
    
    Returns:
        str: Task ID of the next task to execute
        - 'full_backup_task' for Saturday
        - 'incremental_backup_task' for weekdays
    """
    execution_date = context['execution_date']
    # Pendulum day_of_week: 0=Monday, 1=Tuesday, ..., 5=Saturday, 6=Sunday
    day_of_week = execution_date.day_of_week
    
    if day_of_week == 5:  # Saturday
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'


with DAG(
    dag_id='backup_strategy_selector',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    description='Determine whether to run a full or incremental database backup, '
                'verify the resulting backup, and finalize the maintenance workflow.',
    tags=['database_maintenance', 'backup'],
) as dag:
    
    # Step 1: Start backup process (orchestration marker)
    start_backup_process = EmptyOperator(
        task_id='start_backup_process',
    )
    
    # Step 2: Date check task - branch based on day of week
    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=determine_backup_strategy,
    )
    
    # Step 3a: Full backup task (Saturday)
    # Replace with actual database backup command for target database
    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command=(
            'echo "Performing full database backup on {{ ds }}" && '
            'echo "Backup file created: /backups/full_backup_{{ ds_nodash }}.bak" && '
            'sleep 5'
        ),
    )
    
    # Step 3b: Incremental backup task (Weekdays)
    # Replace with actual incremental backup command for target database
    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command=(
            'echo "Performing incremental database backup on {{ ds }}" && '
            'echo "Backup file created: /backups/incr_backup_{{ ds_nodash }}.bak" && '
            'sleep 5'
        ),
    )
    
    # Step 4: Verify backup task (merge point after branch)
    # Replace with actual backup verification command
    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command=(
            'echo "Verifying backup integrity and completeness" && '
            'echo "Verification result: SUCCESS" && '
            'sleep 3'
        ),
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Step 5: Backup complete (orchestration marker)
    backup_complete = EmptyOperator(
        task_id='backup_complete',
    )
    
    # Define task dependencies
    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete