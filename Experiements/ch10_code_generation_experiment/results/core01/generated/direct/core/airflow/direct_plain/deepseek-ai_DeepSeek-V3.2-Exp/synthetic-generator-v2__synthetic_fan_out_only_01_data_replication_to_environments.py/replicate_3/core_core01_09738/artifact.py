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

def generate_snapshot_filename():
    """Generate the snapshot filename with current date."""
    date_str = datetime.now().strftime('%Y%m%d')
    return f'/tmp/prod_snapshot_{date_str}.csv'

def copy_to_dev(**context):
    """Copy snapshot to development database."""
    snapshot_file = context['ti'].xcom_pull(task_ids='dump_prod_csv')
    # Placeholder for actual database copy command
    # Example: psql -h dev_host -U user -d dev_db -c "\copy table FROM '{snapshot_file}' CSV HEADER"
    print(f"Copying {snapshot_file} to development database")
    # In practice, implement actual database copy logic here
    return f"Copied to dev: {snapshot_file}"

def copy_to_staging(**context):
    """Copy snapshot to staging database."""
    snapshot_file = context['ti'].xcom_pull(task_ids='dump_prod_csv')
    # Placeholder for actual database copy command
    print(f"Copying {snapshot_file} to staging database")
    # In practice, implement actual database copy logic here
    return f"Copied to staging: {snapshot_file}"

def copy_to_qa(**context):
    """Copy snapshot to QA database."""
    snapshot_file = context['ti'].xcom_pull(task_ids='dump_prod_csv')
    # Placeholder for actual database copy command
    print(f"Copying {snapshot_file} to QA database")
    # In practice, implement actual database copy logic here
    return f"Copied to qa: {snapshot_file}"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments',
    default_args=default_args,
    description='Dump production database snapshot and replicate to dev, staging, and QA environments',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data_replication', 'fan_out_only', 'database_replication_fanout'],
) as dag:

    # Task 1: Dump production database to CSV
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command='echo "Placeholder: Dumping production database to CSV" && '
                     f'echo "dummy,data,here" > /tmp/prod_snapshot_{{{{ ds_nodash }}}}.csv && '
                     f'echo /tmp/prod_snapshot_{{{{ ds_nodash }}}}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Task 2: Copy to development database
    copy_dev = PythonOperator(
        task_id='copy_dev',
        python_callable=copy_to_dev,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Task 3: Copy to staging database
    copy_staging = PythonOperator(
        task_id='copy_staging',
        python_callable=copy_to_staging,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Task 4: Copy to QA database
    copy_qa = PythonOperator(
        task_id='copy_qa',
        python_callable=copy_to_qa,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Set up dependencies: dump_prod_csv runs first, then all three copy tasks run in parallel
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]