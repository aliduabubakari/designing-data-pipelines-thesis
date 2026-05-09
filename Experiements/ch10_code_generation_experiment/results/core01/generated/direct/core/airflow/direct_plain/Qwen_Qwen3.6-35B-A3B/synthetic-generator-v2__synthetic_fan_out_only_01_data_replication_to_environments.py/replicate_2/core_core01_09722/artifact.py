from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="database_replication_fanout",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    tags=["data_replication", "fan_out"],
) as dag:

    dump_prod_csv = BashOperator(
        task_id="dump_prod_csv",
        # Illustrative pg_dump command; replace with actual DB engine utility as needed
        bash_command="pg_dump -h prod_db_host -U prod_user -d prod_db -t public -F p > /tmp/prod_snapshot_$(date +%Y%m%d).csv",
    )

    copy_dev = BashOperator(
        task_id="copy_dev",
        # Illustrative psql copy command; replace with actual DB engine utility as needed
        bash_command="psql -h dev_db_host -U dev_user -d dev_db -c \"\\copy target_table FROM '/tmp/prod_snapshot_$(date +%Y%m%d).csv' WITH CSV HEADER\"",
    )

    copy_staging = BashOperator(
        task_id="copy_staging",
        bash_command="psql -h staging_db_host -U staging_user -d staging_db -c \"\\copy target_table FROM '/tmp/prod_snapshot_$(date +%Y%m%d).csv' WITH CSV HEADER\"",
    )

    copy_qa = BashOperator(
        task_id="copy_qa",
        bash_command="psql -h qa_db_host -U qa_user -d qa_db -c \"\\copy target_table FROM '/tmp/prod_snapshot_$(date +%Y%m%d).csv' WITH CSV HEADER\"",
    )

    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]