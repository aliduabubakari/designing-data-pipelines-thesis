from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def decide_backup_strategy(**context):
    execution_date = context['execution_date']
    day_of_week = execution_date.weekday()
    if day_of_week == 5:
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'

with DAG(
    dag_id='backup_strategy_selector',
    default_args=default_args,
    description='Determine full or incremental database backup based on day of week, verify backup, and finalize.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['database_maintenance', 'batch', 'branch_merge'],
) as dag:

    start_backup_process = DummyOperator(
        task_id='start_backup_process',
    )

    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=decide_backup_strategy,
        provide_context=True,
    )

    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Running full backup for date {{ execution_date.strftime("%Y-%m-%d") }}" && touch /tmp/backup_full_{{ ds_nodash }}.tar',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Running incremental backup for date {{ execution_date.strftime("%Y-%m-%d") }}" && touch /tmp/backup_incr_{{ ds_nodash }}.tar',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup file" && ls -la /tmp/backup_*_{{ ds_nodash }}.tar 2>/dev/null && echo "Verification successful"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    backup_complete = DummyOperator(
        task_id='backup_complete',
        trigger_rule='none_failed',
    )

    start_backup_process >> date_check_task
    date_check_task >> full_backup_task
    date_check_task >> incremental_backup_task
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete