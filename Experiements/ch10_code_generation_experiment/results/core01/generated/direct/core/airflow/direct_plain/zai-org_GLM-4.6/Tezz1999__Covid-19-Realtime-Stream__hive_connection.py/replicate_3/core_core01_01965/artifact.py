from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator

with DAG(
    dag_id="Tezz1999__Covid-19-Realtime-Stream__hive_connection.py",
    dag_display_name="hive_script",
    description="Execute Hive database operations including database creation, table creation, and data insertion",
    schedule_interval="00 1 * * *",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    tags=["hive", "batch", "linear"],
    default_args={
        "owner": "airflow",
        "retries": 1,
    },
) as dag:
    
    run_after_loop = BashOperator(
        task_id="run_after_loop",
        bash_command="echo `whoami`",
    )
    
    hive_script_task = HiveOperator(
        task_id="hive_script_task",
        hql=(
            "create database if not exists mydb; "
            "CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); "
            "insert into mydb.test_af values (2);"
        ),
        hive_conn_id="hive_local",
    )
    
    run_after_loop >> hive_script_task