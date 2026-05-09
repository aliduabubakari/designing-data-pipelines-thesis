from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql_sensor import SqlSensor

# Default arguments for the DAG
default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# Define the DAG
with DAG(
    dag_id='database_partition_check_etl',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Wait for daily orders-table partition, then extract, transform, and load incremental orders data.',
    tags=['orders_etl', 'sensor_gated'],
) as dag:

    def extract_incremental_callable(**context):
        # Placeholder for actual extraction logic
        # Assumes database_conn is available via Airflow connection
        from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
        # In practice, this would be a custom function using a database hook
        # For this example, we simulate the step
        print("Extracting incremental orders from partitioned table 'orders'")

    def transform_callable(**context):
        # Placeholder for transformation logic
        print("Transforming extracted orders data")

    def load_callable(**context):
        # Placeholder for loading logic
        print("Loading transformed orders into fact_orders table")

    # Step 1: Wait for the daily partition to become available
    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="SELECT 1 FROM orders WHERE partition_date = '{{ ds }}' LIMIT 1;",
        timeout=3600,
        poke_interval=300,
        success=lambda x: x is not None and len(x) > 0,
    )

    # Step 2: Extract incremental orders
    extract_incremental = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental_callable,
    )

    # Step 3: Transform the data
    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_callable,
    )

    # Step 4: Load into fact table
    load = PythonOperator(
        task_id='load',
        python_callable=load_callable,
    )

    # Set task dependencies
    wait_partition >> extract_incremental >> transform >> load