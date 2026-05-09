from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='database_replication_fanout',
    default_args=default_args,
    description='Dump a production database snapshot and replicate it independently to development, staging, and QA environments.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data_replication', 'fan_out'],
) as dag:

    # The snapshot filename uses the execution date to ensure idempotency and correct naming
    # Using Airflow macros to handle the date formatting for the shell command
    snapshot_file = "/tmp/prod_snapshot_{{ ds_nodash }}.csv"

    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command=f"echo 'Dumping production database to {snapshot_file}' && touch {snapshot_file}",
        # In a real scenario, this would be: 
        # bash_command=f"pg_dump -h prod_host -U prod_user prod_db > {snapshot_file}"
    )

    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command=f"echo 'Copying {snapshot_file} to Dev_DB' && sleep 5",
        # In a real scenario, this would be:
        # bash_command=f"psql -h dev_host -U dev_user Dev_DB < {snapshot_file}"
    )

    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command=f"echo 'Copying {snapshot_file} to Staging_DB' && sleep 5",
        # In a real scenario, this would be:
        # bash_command=f"psql -h staging_host -U staging_user Staging_DB < {snapshot_file}"
    )

    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command=f"echo 'Copying {snapshot_file} to QA_DB' && sleep 5",
        # In a real scenario, this would be:
        # bash_command=f"psql -h qa_host -U qa_user QA_DB < {snapshot_file}"
    )

    # Define the fan-out topology
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]