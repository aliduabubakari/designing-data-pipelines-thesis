from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='Tezz1999__Covid_19_Realtime_Stream__hive_connection',
    description='Execute Hive database operations including database creation, table creation, and data insertion',
    default_args=default_args,
    schedule_interval='00 1 * * *',
    start_date=days_ago(1),
    catchup=False,
    tags=['hive', 'batch', 'linear'],
) as dag:

    run_after_loop = BashOperator(
        task_id='run_after_loop',
        bash_command='echo `whoami`',
    )

    hive_script_task = HiveOperator(
        task_id='hive_script_task',
        hql="""
            CREATE DATABASE IF NOT EXISTS mydb;
            CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
            INSERT INTO mydb.test_af VALUES (2);
        """,
        hive_cli_conn_id='hive_local',
    )

    run_after_loop >> hive_script_task