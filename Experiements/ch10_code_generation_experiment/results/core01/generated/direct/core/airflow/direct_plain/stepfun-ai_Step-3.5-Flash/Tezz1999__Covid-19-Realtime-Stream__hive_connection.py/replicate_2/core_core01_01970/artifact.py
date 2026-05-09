from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2021, 1, 1),
}

with DAG(
    dag_id='Tezz1999__Covid-19-Realtime-Stream__hive_connection',
    default_args=default_args,
    description='hive_script',
    schedule_interval='00 1 * * *',
    catchup=False,
    tags=['hive', 'covid'],
) as dag:

    run_after_loop = BashOperator(
        task_id='run_after_loop',
        bash_command='echo `whoami`',
    )

    hive_script_task = HiveOperator(
        task_id='hive_script_task',
        hql='create database if not exists mydb; CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int); insert into mydb.test_af values (2);',
        hive_cli_conn_id='hive_local',
    )

    run_after_loop >> hive_script_task