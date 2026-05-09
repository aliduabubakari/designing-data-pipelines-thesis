from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
}

with DAG(
    'hive_script',
    default_args=default_args,
    schedule_interval='00 1 * * *',
    catchup=False,
    tags=['hive', 'database'],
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