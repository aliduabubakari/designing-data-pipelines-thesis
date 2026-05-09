"""
Backup Strategy Selector DAG

Determines whether to run a full or incremental database backup,
verifies the resulting backup, and finalizes the maintenance workflow.

Branch decision: Full backup on Saturday, incremental backups on weekdays.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule


# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def determine_backup_strategy(**kwargs):
    """
    Determine backup strategy based on day of week.
    
    Returns:
        str: Task ID of the backup task to execute
            - 'full_backup_task' for Saturday
            - 'incremental_backup_task' for weekdays
    """
    execution_date = kwargs['execution_date']
    day_of_week = execution_date.weekday()  # 0=Monday, 5=Saturday, 6=Sunday
    
    # Saturday (5) triggers full backup
    if day_of_week == 5:
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'


with DAG(
    dag_id='backup_strategy_selector',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['database_maintenance', 'backup', 'branch_merge'],
) as dag:
    
    # Task 1: Start backup process - orchestration marker
    start_backup_process = EmptyOperator(
        task_id='start_backup_process',
        doc='Initialize the backup workflow',
    )
    
    # Task 2: Date check - branching decision
    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=determine_backup_strategy,
        doc='Determine the day of week and choose the backup strategy',
    )
    
    # Task 3: Full backup - executed on Saturday
    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command=(
            'echo "Performing full database backup" && '
            'echo "Backup file: backup_{{ ds }}_full.bak" && '
            'echo "Full backup completed successfully"'
        ),
        doc='Perform a full database backup',
    )
    
    # Task 4: Incremental backup - executed on weekdays
    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command=(
            'echo "Performing incremental database backup" && '
            'echo "Backup file: backup_{{ ds }}_incremental.bak" && '
            'echo "Incremental backup completed successfully"'
        ),
        doc='Perform an incremental database backup',
    )
    
    # Task 5: Verify backup - runs after either backup task completes
    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command=(
            'echo "Verifying backup integrity and completeness" && '
            'echo "Checksum validation: PASSED" && '
            'echo "Backup verification: SUCCESS"'
        ),
        trigger_rule=TriggerRule.NONE_FAILED,
        doc='Verify backup integrity and completeness',
    )
    
    # Task 6: Backup complete - orchestration marker
    backup_complete = EmptyOperator(
        task_id='backup_complete',
        trigger_rule=TriggerRule.NONE_FAILED,
        doc='Finalize the backup workflow',
    )
    
    # Define task dependencies
    # start -> date_check -> [full_backup | incremental_backup] -> verify -> complete
    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    [full_backup_task, incremental_backup_task] >> verify_backup_task
    verify_backup_task >> backup_complete