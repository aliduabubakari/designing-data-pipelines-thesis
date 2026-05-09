from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
}

with DAG(
    'hive_script',
    default_args=default_args,
    description='Execute Hive database operations',
    schedule_interval='00 1 * * *',
    catchup=False,
    tags=['hive', 'batch'],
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
    )

    run_after_loop >> hive_script_task