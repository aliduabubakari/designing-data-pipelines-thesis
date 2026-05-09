"""
Backup Strategy Selector DAG

Determines whether to run a full or incremental database backup based on day of week,
verifies the resulting backup, and finalizes the maintenance workflow.
- Full backup on Saturday
- Incremental backup on weekdays
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule


def determine_backup_strategy(**kwargs):
    """
    Determine backup strategy based on day of week.

    Returns:
        str: Task ID of the next task to execute
            - 'full_backup_task' for Saturday
            - 'incremental_backup_task' for weekdays
    """
    execution_date = kwargs['execution_date']
    # Saturday is weekday 5 (Monday=0, Sunday=6)
    if execution_date.weekday() == 5:
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='backup_strategy_selector',
    default_args=default_args,
    description='Determine whether to run a full or incremental database backup, '
                'verify the resulting backup, and finalize the maintenance workflow.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    start_backup_process = EmptyOperator(
        task_id='start_backup_process',
    )

    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=determine_backup_strategy,
    )

    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Performing full database backup" && sleep 5',
    )

    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Performing incremental database backup" && sleep 3',
    )

    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup integrity and completeness"',
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    backup_complete = EmptyOperator(
        task_id='backup_complete',
    )

    # Define task dependencies
    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    [full_backup_task, incremental_backup_task] >> verify_backup_task
    verify_backup_task >> backup_complete