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
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    'database_replication_fanout',
    default_args=default_args,
    description='Dump a production database snapshot and replicate it independently to dev, staging, and QA environments.',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_replication', 'fan_out_only'],
) as dag:

    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command='pg_dump -U prod_user -h prod-db-host --csv mydb > /tmp/prod_snapshot_$(date +%Y%m%d).csv',
        # Note: pg_dump is used as a placeholder; replace with actual command per your DB engine
    )

    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command='psql -U dev_user -h dev-db-host -d Dev_DB -c "\\copy mytable FROM \'/tmp/prod_snapshot_$(date +%Y%m%d).csv\' WITH CSV HEADER"',
        # Note: psql \\copy is used as a placeholder; replace with actual command per your DB engine and table
    )

    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command='psql -U staging_user -h staging-db-host -d Staging_DB -c "\\copy mytable FROM \'/tmp/prod_snapshot_$(date +%Y%m%d).csv\' WITH CSV HEADER"',
    )

    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command='psql -U qa_user -h qa-db-host -d QA_DB -c "\\copy mytable FROM \'/tmp/prod_snapshot_$(date +%Y%m%d).csv\' WITH CSV HEADER"',
    )

    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]