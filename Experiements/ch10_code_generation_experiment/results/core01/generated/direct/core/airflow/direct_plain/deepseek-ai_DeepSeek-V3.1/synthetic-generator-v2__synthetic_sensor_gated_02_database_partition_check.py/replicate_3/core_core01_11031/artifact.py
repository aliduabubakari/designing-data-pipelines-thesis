from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': days_ago(1),
}

def extract_incremental_func(**kwargs):
    # Placeholder for extract logic
    # This function would connect to database_conn and extract new orders
    pass

def transform_func(**kwargs):
    # Placeholder for transform logic
    # This function would transform the extracted data
    pass

def load_func(**kwargs):
    # Placeholder for load logic
    # This function would load transformed data into fact_orders table
    pass

with DAG(
    'database_partition_check_etl',
    default_args=default_args,
    description='Wait for daily orders partition, then extract, transform, and load incremental orders data',
    schedule_interval='@daily',
    catchup=False,
    start_date=datetime(2024, 1, 1),
) as dag:

    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="SELECT 1 FROM orders WHERE partition_column = '{{ ds }}'",
        mode='poke',
        timeout=3600,
        poke_interval=300,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    extract_incremental = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    load = PythonOperator(
        task_id='load',
        python_callable=load_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    wait_partition >> extract_incremental >> transform >> load