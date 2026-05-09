"""
Database Partition Check ETL Pipeline

Waits for a daily orders-table partition, then extracts, transforms,
and loads incremental orders data.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor

# Default arguments matching observed retry policy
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
    tags=["orders_etl", "sensor_gated", "batch"],
) as dag:

    # Step 1: Wait for daily partition availability
    wait_partition = SqlSensor(
        task_id="wait_partition",
        conn_id="database_conn",
        sql="""
            SELECT 1
            FROM orders
            WHERE order_date = CURRENT_DATE
            LIMIT 1
        """,
        timeout=3600,
        poke_interval=300,
    )

    # Step 2: Extract incremental orders from ready partition
    def extract_incremental(**context):
        """
        Extract new orders from the ready partition.
        Connects to database_conn and extracts incremental data.
        """
        execution_date = context["execution_date"]
        print(f"Extracting incremental orders for {execution_date}")
        # Placeholder: In production, query orders table for partition data
        extracted_orders = {
            "data": "extracted_orders_payload",
            "execution_date": execution_date.isoformat(),
            "record_count": 0,
        }
        context["ti"].xcom_push(key="extracted_orders", value=extracted_orders)
        return extracted_orders

    extract_incremental_task = PythonOperator(
        task_id="extract_incremental",
        python_callable=extract_incremental,
    )

    # Step 3: Transform extracted orders dataset
    def transform(**context):
        """
        Transform the extracted orders dataset.
        Applies business logic and data cleansing transformations.
        """
        ti = context["ti"]
        extracted_orders = ti.xcom_pull(
            task_ids="extract_incremental", key="extracted_orders"
        )
        print(f"Transforming extracted orders: {extracted_orders}")
        # Placeholder: In production, apply transformation logic
        transformed_orders = {
            "data": "transformed_orders_payload",
            "source": extracted_orders,
            "transformed_at": datetime.utcnow().isoformat(),
        }
        ti.xcom_push(key="transformed_orders", value=transformed_orders)
        return transformed_orders

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    # Step 4: Load transformed orders into target fact table
    def load(**context):
        """
        Load transformed orders into the target fact_orders table.
        Connects to database_conn and performs the final load operation.
        """
        ti = context["ti"]
        transformed_orders = ti.xcom_pull(
            task_ids="transform", key="transformed_orders"
        )
        print(f"Loading transformed orders to fact_orders: {transformed_orders}")
        # Placeholder: In production, execute INSERT/UPSERT to fact_orders
        result = {
            "status": "success",
            "target_table": "fact_orders",
            "records_loaded": 0,
        }
        return result

    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    # Define explicit dependencies
    wait_partition >> extract_incremental_task >> transform_task >> load_task