from airflow import DAG
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'hive_script',
    default_args=default_args,
    description='Execute Hive database operations',
    schedule_interval='00 1 * * *',
    start_date=days_ago(1),
    catchup=False,
    tags=['hive', 'batch'],
) as dag:

    run_after_loop = BashOperator(
        task_id='run_after_loop',
        bash_command='echo `whoami`',
    )

    hive_script_task = HiveOperator(
        task_id='hive_script_task',
        hql='''create database if not exists mydb;
                CREATE TABLE IF NOT EXISTS mydb.test_af(`test` int);
                insert into mydb.test_af values (2);''',
    )

    run_after_loop >> hive_script_task