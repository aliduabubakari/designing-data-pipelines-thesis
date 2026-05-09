from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2023, 1, 1),
    "retries": 1,
}

with DAG(
    dag_id="Tezz1999__Covid-19-Realtime-Stream__hive_connection",
    schedule_interval="0 1 * * *",
    catchup=False,
    default_args=default_args,
    tags=["hive", "batch"],
) as dag:

    run_after_loop = BashOperator(
        task_id="run_after_loop",
        bash_command="echo `whoami`",
    )

    hive_script_task = HiveOperator(
        task_id="hive_script_task",
        hql="""
        create database if not exists mydb;
        CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
        insert into mydb.test_af values (2);
        """,
        conn_id="hive_local",
    )

    run_after_loop >> hive_script_task