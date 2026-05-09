import os
from datetime import datetime, timedelta
from airflow import DAG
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

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments',
    description='Dump production database snapshot and replicate to dev, staging, and QA environments',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data_replication', 'fan_out_only'],
) as dag:
    
    # Generate date string for filename
    date_str = "{{ ds_nodash }}"
    
    # Step 1: Dump production database to CSV
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command=f'echo "Dumping production database to CSV" && '
                     f'# Replace with actual database dump command '
                     f'# Example: psql -h prod_host -U user -d database -c "COPY (SELECT * FROM table) TO STDOUT WITH CSV HEADER" > /tmp/prod_snapshot_{date_str}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 2: Copy to development database
    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command=f'echo "Copying snapshot to development database" && '
                     f'# Replace with actual database load command for Dev_DB '
                     f'# Example: psql -h dev_host -U user -d dev_db -c "COPY table FROM STDIN WITH CSV HEADER" < /tmp/prod_snapshot_{date_str}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 3: Copy to staging database
    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command=f'echo "Copying snapshot to staging database" && '
                     f'# Replace with actual database load command for Staging_DB '
                     f'# Example: psql -h staging_host -U user -d staging_db -c "COPY table FROM STDIN WITH CSV HEADER" < /tmp/prod_snapshot_{date_str}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 4: Copy to QA database
    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command=f'echo "Copying snapshot to QA database" && '
                     f'# Replace with actual database load command for QA_DB '
                     f'# Example: psql -h qa_host -U user -d qa_db -c "COPY table FROM STDIN WITH CSV HEADER" < /tmp/prod_snapshot_{date_str}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Set up dependencies for fan-out pattern
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]