from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SqlOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# Define the DAG
with DAG(
    dag_id='database_partition_check_etl',
    default_args=default_args,
    description='Wait for daily orders partition, then extract, transform, and load incremental orders',
    schedule_interval='@daily',
    catchup=False,
    tags=['orders_etl', 'sensor_gated'],
) as dag:

    # Task 1: wait_partition - Wait until daily partition becomes available
    wait_partition = SqlSensor(
        task_id='wait_partition',
        sql="""
            SELECT 1 
            FROM orders 
            WHERE partition_date = '{{ ds }}' 
            LIMIT 1;
        """,
        conn_id='database_conn',
        timeout=3600,
        poke_interval=300,
        mode='reschedule',
    )

    # Task 2: extract_incremental - Extract new orders from the ready partition
    extract_incremental = SqlOperator(
        task_id='extract_incremental',
        sql="""
            CREATE TABLE IF NOT EXISTS extracted_orders AS
            SELECT * 
            FROM orders 
            WHERE partition_date = '{{ ds }}'
            AND order_id > COALESCE(
                (SELECT MAX(order_id) FROM fact_orders), 
                0
            );
        """,
        conn_id='database_conn',
    )

    # Task 3: transform - Transform the extracted orders dataset
    def transform_orders(**context):
        """
        Placeholder transformation function.
        In a real implementation, this would read from extracted_orders,
        apply business transformations, and write to transformed_orders.
        """
        # Log transformation start
        print("Starting transformation of extracted orders")
        
        # Placeholder: actual transformation logic would go here
        # Example: data cleansing, enrichment, aggregation, etc.
        
        print("Transformation completed successfully")
        return "transform_complete"

    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_orders,
        provide_context=True,
    )

    # Task 4: load - Load transformed orders into the target fact table
    load = SqlOperator(
        task_id='load',
        sql="""
            INSERT INTO fact_orders
            SELECT * FROM transformed_orders
            ON CONFLICT (order_id) DO UPDATE SET
                updated_at = EXCLUDED.updated_at,
                -- Add other columns as needed
                status = EXCLUDED.status;
        """,
        conn_id='database_conn',
    )

    # Define task dependencies
    wait_partition >> extract_incremental >> transform >> load