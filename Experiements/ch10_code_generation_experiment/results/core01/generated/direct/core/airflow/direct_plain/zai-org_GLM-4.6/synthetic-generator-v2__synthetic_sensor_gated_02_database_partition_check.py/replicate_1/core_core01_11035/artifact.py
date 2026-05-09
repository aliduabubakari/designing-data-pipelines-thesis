from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
from typing import Any


def extract_incremental_orders(**context: Any) -> None:
    """Extract new orders from the ready partition."""
    hook = PostgresHook(postgres_conn_id="database_conn")
    
    # Get the execution date to determine the partition
    execution_date = context["execution_date"].strftime("%Y-%m-%d")
    
    # Extract incremental orders from the partition
    sql = f"""
    SELECT * FROM orders 
    WHERE DATE(order_date) = '{execution_date}'
    """
    
    # For demonstration, we'll just log the extraction
    records = hook.get_records(sql)
    print(f"Extracted {len(records)} orders from partition {execution_date}")
    
    # In a real implementation, you might save to XComs or a temporary location
    context["task_instance"].xcom_push(key="extracted_orders", value=records)


def transform_orders(**context: Any) -> None:
    """Transform the extracted orders dataset."""
    # Get extracted orders from XCom
    ti = context["task_instance"]
    records = ti.xcom_pull(task_ids="extract_incremental", key="extracted_orders")
    
    if not records:
        print("No orders to transform")
        return
    
    # Convert to DataFrame for transformation
    df = pd.DataFrame(records)
    
    # Example transformations (adjust based on actual requirements)
    # 1. Add derived columns
    # 2. Clean data
    # 3. Aggregate if needed
    
    print(f"Transformed {len(df)} orders")
    
    # Store transformed data
    ti.xcom_push(key="transformed_orders", value=df.to_dict("records"))


def load_orders_to_fact(**context: Any) -> None:
    """Load transformed orders into the target fact table."""
    # Get transformed orders from XCom
    ti = context["task_instance"]
    records = ti.xcom_pull(task_ids="transform", key="transformed_orders")
    
    if not records:
        print("No transformed orders to load")
        return
    
    hook = PostgresHook(postgres_conn_id="database_conn")
    
    # In a real implementation, you would:
    # 1. Create the fact table if it doesn't exist
    # 2. Insert/merge the transformed data
    
    # For demonstration, we'll just log the load
    print(f"Loading {len(records)} transformed orders to fact_orders table")
    
    # Example insert statement (adjust based on actual schema)
    # hook.insert_rows(table="fact_orders", rows=records, target_fields=[...])


with DAG(
    dag_id="database_partition_check_etl",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    tags=["orders_etl", "sensor_gated"],
    description="Wait for a daily orders-table partition, then extract, transform, and load incremental orders data.",
) as dag:
    
    wait_partition = SqlSensor(
        task_id="wait_partition",
        conn_id="database_conn",
        sql="""
        SELECT 1 
        FROM information_schema.tables 
        WHERE table_name = 'orders' 
        AND EXISTS (
            SELECT 1 
            FROM orders 
            WHERE DATE(order_date) = '{{{{ ds }}}}'
            LIMIT 1
        )
        """,
        timeout=3600,
        poke_interval=300,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
        mode="poke",
    )
    
    extract_incremental = PythonOperator(
        task_id="extract_incremental",
        python_callable=extract_incremental_orders,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )
    
    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_orders,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )
    
    load = PythonOperator(
        task_id="load",
        python_callable=load_orders_to_fact,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )
    
    # Define dependencies
    wait_partition >> extract_incremental >> transform >> load