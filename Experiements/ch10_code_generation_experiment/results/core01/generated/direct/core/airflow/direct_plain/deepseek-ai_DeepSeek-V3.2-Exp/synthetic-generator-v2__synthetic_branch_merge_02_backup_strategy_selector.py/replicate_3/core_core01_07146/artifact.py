import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def determine_backup_strategy(**context):
    """
    Determine backup strategy based on day of week.
    Saturday -> full backup, weekdays -> incremental backup.
    """
    execution_date = context['execution_date']
    day_of_week = execution_date.weekday()  # Monday=0, Sunday=6
    
    if day_of_week == 5:  # Saturday (0=Monday, 5=Saturday)
        return 'full_backup_task'
    else:
        return 'incremental_backup_task'

with DAG(
    dag_id='backup_strategy_selector',
    default_args=default_args,
    description='Determine and execute full or incremental database backup',
    schedule_interval='@daily',
    catchup=False,
    tags=['database_maintenance', 'backup'],
) as dag:

    start_backup_process = DummyOperator(
        task_id='start_backup_process',
    )

    date_check_task = BranchPythonOperator(
        task_id='date_check_task',
        python_callable=determine_backup_strategy,
        provide_context=True,
    )

    full_backup_task = BashOperator(
        task_id='full_backup_task',
        bash_command='echo "Performing full database backup" && '
                     'touch /tmp/backup_full_$(date +%Y%m%d_%H%M%S).bak',
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    incremental_backup_task = BashOperator(
        task_id='incremental_backup_task',
        bash_command='echo "Performing incremental database backup" && '
                     'touch /tmp/backup_inc_$(date +%Y%m%d_%H%M%S).bak',
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    verify_backup_task = BashOperator(
        task_id='verify_backup_task',
        bash_command='echo "Verifying backup integrity" && '
                     'echo "verification_result: SUCCESS" > /tmp/verification_result.txt',
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    backup_complete = DummyOperator(
        task_id='backup_complete',
        trigger_rule='none_failed',
    )

    # Set up dependencies
    start_backup_process >> date_check_task
    date_check_task >> full_backup_task
    date_check_task >> incremental_backup_task
    full_backup_task >> verify_backup_task
    incremental_backup_task >> verify_backup_task
    verify_backup_task >> backup_complete