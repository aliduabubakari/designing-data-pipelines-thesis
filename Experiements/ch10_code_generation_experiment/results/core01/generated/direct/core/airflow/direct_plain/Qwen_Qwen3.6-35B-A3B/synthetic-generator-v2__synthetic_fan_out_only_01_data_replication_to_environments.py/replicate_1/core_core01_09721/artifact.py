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
    default_args=default_args,
    description="Dump production DB snapshot and replicate to dev, staging, and QA environments",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["data_replication", "fan_out"],
) as dag:

    dump_prod_csv = BashOperator(
        task_id="dump_prod_csv",
        bash_command="pg_dump -U prod -t public -F p prod_db > /tmp/prod_snapshot_$(date +%Y%m%d).csv",
    )

    copy_dev = BashOperator(
        task_id="copy_dev",
        bash_command='psql -U dev -d Dev_DB -c "\\copy target_table FROM /tmp/prod_snapshot_$(date +%Y%m%d).csv CSV HEADER"',
    )

    copy_staging = BashOperator(
        task_id="copy_staging",
        bash_command='psql -U staging -d Staging_DB -c "\\copy target_table FROM /tmp/prod_snapshot_$(date +%Y%m%d).csv CSV HEADER"',
    )

    copy_qa = BashOperator(
        task_id="copy_qa",
        bash_command='psql -U qa -d QA_DB -c "\\copy target_table FROM /tmp/prod_snapshot_$(date +%Y%m%d).csv CSV HEADER"',
    )

    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]