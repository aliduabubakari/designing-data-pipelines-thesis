from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'database_replication_fanout',
    default_args=default_args,
    description='Dump production database snapshot and replicate to dev, staging, and QA environments',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_replication'],
) as dag:

    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command='echo "Dumping production database to CSV. Actual command would connect to prod DB and export to /tmp/prod_snapshot_$(date +%Y%m%d).csv"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command='echo "Copying snapshot to dev database. Actual command would load /tmp/prod_snapshot_$(date +%Y%m%d).csv into Dev_DB"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command='echo "Copying snapshot to staging database. Actual command would load /tmp/prod_snapshot_$(date +%Y%m%d).csv into Staging_DB"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command='echo "Copying snapshot to QA database. Actual command would load /tmp/prod_snapshot_$(date +%Y%m%d).csv into QA_DB"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]