from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments",
    dag_display_name="database_replication_fanout",
    description="Dump a production database snapshot and replicate it independently to development, staging, and QA environments",
    schedule_interval="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["data_replication", "fan_out_only"],
    default_args={
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=5),
    },
) as dag:
    dump_prod_csv = BashOperator(
        task_id="dump_prod_csv",
        bash_command="pg_dump $PROD_DB_URL --csv --data-only > /tmp/prod_snapshot_$(date +%Y%m%d).csv",
    )

    copy_dev = BashOperator(
        task_id="copy_dev",
        bash_command="psql $DEV_DB_URL -c \"\\copy target_table from '/tmp/prod_snapshot_$(date +%Y%m%d).csv' with csv\""
    )

    copy_staging = BashOperator(
        task_id="copy_staging",
        bash_command="psql $STAGING_DB_URL -c \"\\copy target_table from '/tmp/prod_snapshot_$(date +%Y%m%d).csv' with csv\""
    )

    copy_qa = BashOperator(
        task_id="copy_qa",
        bash_command="psql $QA_DB_URL -c \"\\copy target_table from '/tmp/prod_snapshot_$(date +%Y%m%d).csv' with csv\""
    )

    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]