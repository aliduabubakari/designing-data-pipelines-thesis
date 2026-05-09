from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def determine_backup_strategy(**context):
    """Branch logic: full backup on Saturday, incremental on weekdays."""
    execution_date = context['execution_date']
    # Python weekday: Monday=0, Sunday=6. Saturday=5.
    if execution_date.weekday() == 5:  # Saturday
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'


def verify_backup_integrity(**context):
    """Verify backup file integrity using shell command pattern."""
    ti = context['ti']
    # Determine which backup task ran by checking upstream task states
    upstream_task_ids = ['full_backup_task', 'incremental_backup_task']
    backup_file = None
    
    for task_id in upstream_task_ids:
        # Only pull XCom from tasks that actually succeeded (not skipped)
        state = ti.get_previous_ti(task_id=task_id).state if ti.get_previous_ti(task_id=task_id) else None
        if state == 'success':
            backup_file = ti.xcom_pull(task_ids=task_id, key='return_value')
            break
    
    if not backup_file:
        raise ValueError("No backup file found from upstream backup tasks")
    
    # In a real implementation, this would run a verification shell command
    # For example: f"verify_backup.sh {backup_file}"
    print(f"Verifying backup file: {backup_file}")
    # Return verification result as XCom
    return f"verified_{backup_file}"


with DAG(
    'backup_strategy_selector',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['database_maintenance', 'branch_merge'],
    description='Determine backup strategy based on day of week and verify result',
) as dag:

    # Entry point
    start_backup_process = DummyOperator(
        task_id='start_backup_process',
    )

    # Branch decision based on day of week
    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=determine_backup_strategy,
        provide_context=True,
    )

    # Full database backup (Saturday)
    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Running full backup" && touch /tmp/full_backup_$(date +%Y%m%d).bak && echo "/tmp/full_backup_$(date +%Y%m%d).bak"',
        do_xcom_push=True,
    )

    # Incremental database backup (weekdays)
    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Running incremental backup" && touch /tmp/inc_backup_$(date +%Y%m%d).bak && echo "/tmp/inc_backup_$(date +%Y%m%d).bak"',
        do_xcom_push=True,
    )

    # Verify backup integrity (runs after whichever backup task executed)
    verify_backup_task = PythonOperator(
        task_id='verify_backup_task',
        python_callable=verify_backup_integrity,
        provide_context=True,
    )

    # Finalization
    backup_complete = DummyOperator(
        task_id='backup_complete',
        trigger_rule=TriggerRule.ONE_SUCCESS,  # Proceed if either backup path succeeded
    )

    # Define dependencies
    start_backup_process >> date_check_task
    date_check_task >> [full_backup_task, incremental_backup_task]
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete