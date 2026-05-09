from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='Tezz1999__Covid-19-Realtime-Stream__hive_connection',
    default_args=default_args,
    description='Execute Hive database operations including database creation, table creation, and data insertion',
    schedule_interval='0 1 * * *',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['hive', 'batch'],
) as dag:

    run_after_loop = BashOperator(
        task_id='run_after_loop',
        bash_command='echo `whoami`',
    )

    hive_script_task = SQLExecuteQueryOperator(
        task_id='hive_script_task',
        conn_id='hive_local',
        sql="""
            CREATE DATABASE IF NOT EXISTS mydb;
            CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
            INSERT INTO mydb.test_af VALUES (2);
        """,
    )

    run_after_loop >> hive_script_task