import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments',
    description='Dump production database snapshot and replicate to dev, staging, and QA environments',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['data_replication', 'fan_out_only', 'batch'],
) as dag:
    
    def generate_snapshot_filename():
        """Generate the snapshot filename with current date."""
        from datetime import datetime
        date_str = datetime.now().strftime('%Y%m%d')
        return f'/tmp/prod_snapshot_{date_str}.csv'
    
    # Task 1: Dump production database to CSV
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command='echo "Dumping production database to CSV snapshot" && '
                     'echo "Actual database dump command would go here" && '
                     f'touch /tmp/prod_snapshot_{{{{ ds_nodash }}}}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 2: Copy to development database
    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command='echo "Copying snapshot to development database" && '
                     'echo "Actual database import command for dev would go here"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 3: Copy to staging database
    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command='echo "Copying snapshot to staging database" && '
                     'echo "Actual database import command for staging would go here"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Task 4: Copy to QA database
    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command='echo "Copying snapshot to QA database" && '
                     'echo "Actual database import command for QA would go here"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Set up dependencies: dump_prod_csv runs first, then all three copy tasks run in parallel
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]