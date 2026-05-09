"""
Database Partition Check ETL Pipeline

Waits for a daily orders-table partition, then extracts, transforms,
and loads incremental orders data.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="database_partition_check_etl",
    default_args=default_args,
    description="Wait for a daily orders-table partition, then extract, transform, and load incremental orders data.",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    wait_partition = SqlSensor(
        task_id="wait_partition",
        conn_id="database_conn",
        sql="""
            SELECT 1
            FROM orders
            WHERE partition_date = '{{ ds }}'
            LIMIT 1
        """,
        timeout=3600,
        poke_interval=300,
    )

    def extract_incremental(**context):
        """Extract new orders from the ready partition."""
        execution_date = context["execution_date"]
        print(f"Extracting incremental orders for partition date: {execution_date}")
        # Placeholder: In production, connect to database_conn and extract data
        # from the orders partition into extracted_orders
        return {"status": "extracted", "partition_date": str(execution_date)}

    extract_incremental_task = PythonOperator(
        task_id="extract_incremental",
        python_callable=extract_incremental,
    )

    def transform(**context):
        """Transform the extracted orders dataset."""
        ti = context["ti"]
        extract_result = ti.xcom_pull(task_ids="extract_incremental")
        print(f"Transforming extracted orders data: {extract_result}")
        # Placeholder: In production, apply transformation logic
        # to extracted_orders and produce transformed_orders
        return {"status": "transformed", "source": extract_result}

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    def load(**context):
        """Load transformed orders into the target fact table."""
        ti = context["ti"]
        transform_result = ti.xcom_pull(task_ids="transform")
        print(f"Loading transformed orders to fact_orders: {transform_result}")
        # Placeholder: In production, connect to database_conn and load
        # transformed_orders into fact_orders table
        return {"status": "loaded", "target_table": "fact_orders"}

    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    # Define task dependencies
    wait_partition >> extract_incremental_task >> transform_task >> load_task