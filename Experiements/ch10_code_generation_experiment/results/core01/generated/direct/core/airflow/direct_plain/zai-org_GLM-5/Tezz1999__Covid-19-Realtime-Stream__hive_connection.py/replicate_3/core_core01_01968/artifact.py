"""
Apache Airflow DAG: hive_script
Purpose: Execute Hive database operations including database creation, table creation, and data insertion
Pipeline ID: Tezz1999__Covid-19-Realtime-Stream__hive_connection.py
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='hive_script',
    default_args=default_args,
    description='Execute Hive database operations including database creation, table creation, and data insertion',
    schedule_interval='00 1 * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['hive', 'database', 'etl'],
) as dag:

    run_after_loop = BashOperator(
        task_id='run_after_loop',
        bash_command='echo `whoami`',
    )

    hive_script_task = HiveOperator(
        task_id='hive_script_task',
        hive_cli_conn_id='hive_local',
        hql='''
        CREATE DATABASE IF NOT EXISTS mydb;
        CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
        INSERT INTO mydb.test_af VALUES (2);
        ''',
    )

    # Define task dependencies: run_after_loop -> hive_script_task
    run_after_loop >> hive_script_task