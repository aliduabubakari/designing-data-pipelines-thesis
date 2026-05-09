from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def extract_incremental(**context):
    """Extract new orders from the ready partition."""
    execution_date = context["ds"]
    # Connect to database_conn and extract incremental orders
    # from the orders table partition for the execution date
    print(f"Extracting incremental orders for partition date: {execution_date}")
    # In production: use database hook to query orders table
    # and push extracted_orders to XCom for downstream tasks
    return "extracted_orders"


def transform_orders(**context):
    """Transform the extracted orders dataset."""
    # Pull extracted data from XCom (in production)
    # Apply transformations: cleansing, enrichment, calculations
    print("Transforming extracted orders dataset")
    return "transformed_orders"


def load_orders(**context):
    """Load transformed orders into the target fact table."""
    # Pull transformed data from XCom (in production)
    # Connect to database_conn and load into fact_orders table
    print("Loading transformed orders to fact_orders table")
    return "fact_orders"


with DAG(
    dag_id="database_partition_check_etl",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    wait_partition = SqlSensor(
        task_id="wait_partition",
        conn_id="database_conn",
        sql="SELECT 1 FROM orders WHERE partition_date = '{{ ds }}' LIMIT 1",
        timeout=3600,
        poke_interval=300,
    )

    extract_incremental_task = PythonOperator(
        task_id="extract_incremental",
        python_callable=extract_incremental,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform_orders,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load_orders,
    )

    wait_partition >> extract_incremental_task >> transform_task >> load_task