from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="database_replication_fanout",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    description="Dump production DB snapshot and replicate to dev, staging, and QA environments",
    tags=["data_replication", "fan_out"],
) as dag:

    dump_prod_csv = BashOperator(
        task_id="dump_prod_csv",
        bash_command="echo 'Dumping production database...' && pg_dump -U prod_user -h prod_host prod_db > /tmp/prod_snapshot_$(date +%Y%m%d).csv",
    )

    copy_dev = BashOperator(
        task_id="copy_dev",
        bash_command="echo 'Copying snapshot to Dev_DB...' && psql -U dev_user -h dev_host dev_db < /tmp/prod_snapshot_$(date +%Y%m%d).csv",
    )

    copy_staging = BashOperator(
        task_id="copy_staging",
        bash_command="echo 'Copying snapshot to Staging_DB...' && psql -U staging_user -h staging_host staging_db < /tmp/prod_snapshot_$(date +%Y%m%d).csv",
    )

    copy_qa = BashOperator(
        task_id="copy_qa",
        bash_command="echo 'Copying snapshot to QA_DB...' && psql -U qa_user -h qa_host qa_db < /tmp/prod_snapshot_$(date +%Y%m%d).csv",
    )

    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]