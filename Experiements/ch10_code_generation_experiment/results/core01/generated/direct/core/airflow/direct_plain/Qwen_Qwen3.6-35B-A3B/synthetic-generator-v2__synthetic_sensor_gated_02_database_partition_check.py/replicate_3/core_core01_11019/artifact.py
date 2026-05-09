from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor

logger = logging.getLogger(__name__)


def extract_incremental_callable(**context):
    logger.info("Extracting incremental orders for partition %s", context["ds"])
    return {"extracted_orders": [f"order_{i}" for i in range(10)]}


def transform_callable(**context):
    logger.info("Transforming extracted orders dataset")
    return {"transformed_orders": ["transformed_order_1", "transformed_order_2"]}


def load_callable(**context):
    logger.info("Loading transformed orders into fact_orders table")
    return {"status": "success"}


default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="database_partition_check_etl",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    tags=["orders_etl", "synthetic"],
) as dag:

    wait_partition = SqlSensor(
        task_id="wait_partition",
        sql="SELECT 1 FROM orders WHERE partition_date = '{{ ds }}' LIMIT 1",
        database="database_conn",
        timeout=3600,
        poke_interval=300,
    )

    extract_incremental = PythonOperator(
        task_id="extract_incremental",
        python_callable=extract_incremental_callable,
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_callable,
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_callable,
    )

    wait_partition >> extract_incremental >> transform >> load