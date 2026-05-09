from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.sql import SqlSensor
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

def extract_incremental(**context):
    print("Extracting incremental orders from orders table...")
    return {"extracted_orders": "data"}

def transform(**context):
    print("Transforming extracted orders...")
    return {"transformed_orders": "data"}

def load(**context):
    print("Loading transformed orders into fact_orders...")

with DAG(
    dag_id="database_partition_check_etl",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    description="Wait for a daily orders-table partition, then extract, transform, and load incremental orders data.",
    tags=["orders_etl", "sensor_gated"],
) as dag:

    wait_partition = SqlSensor(
        task_id="wait_partition",
        sql="SELECT 1 FROM orders WHERE partition_date = '{{ ds }}' LIMIT 1",
        sql_conn_id="database_conn",
        timeout=3600,
        poke_interval=300,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    extract_incremental_task = PythonOperator(
        task_id="extract_incremental",
        python_callable=extract_incremental,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    wait_partition >> extract_incremental_task >> transform_task >> load_task