from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.hooks.sql import DbApiHook

# Default arguments based on pipeline description
DEFAULT_ARGS = {
    'owner': 'orders_etl',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def extract_incremental_logic(**kwargs):
    """
    Extract new orders from the ready partition.
    In a real scenario, this would use a Hook to fetch data and push to XCom or S3.
    """
    print("Extracting incremental orders from the 'orders' table...")
    # Logic to interact with database_conn would go here
    return "extracted_orders_data"

def transform_logic(**kwargs):
    """
    Transform the extracted orders dataset.
    """
    ti = kwargs['ti']
    extracted_data = ti.xcom_pull(task_ids='extract_incremental')
    print(f"Transforming data: {extracted_data}")
    return "transformed_orders_data"

def load_logic(**kwargs):
    """
    Load transformed orders into the target fact table.
    """
    ti = kwargs['ti']
    transformed_data = ti.xcom_pull(task_ids='transform')
    print(f"Loading data into 'fact_orders': {transformed_data}")
    # Logic to interact with database_conn would go here

with DAG(
    dag_id='database_partition_check_etl',
    default_args=DEFAULT_ARGS,
    description='Wait for a daily orders-table partition, then extract, transform, and load incremental orders data.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['orders_etl', 'sensor_gated'],
) as dag:

    # 1. wait_partition: Wait until the daily partition becomes available in the 'orders' table.
    # Using SqlSensor to poll the database for the existence of the partition.
    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="""
            SELECT COUNT(*) 
            FROM orders 
            WHERE partition_date = '{{ ds }}'
        """,
        timeout=3600,
        poke_interval=300,
    )

    # 2. extract_incremental: Extract new orders from the ready partition.
    extract_incremental = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental_logic,
    )

    # 3. transform: Transform the extracted orders dataset.
    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_logic,
    )

    # 4. load: Load transformed orders into the target fact table.
    load = PythonOperator(
        task_id='load',
        python_callable=load_logic,
    )

    # Explicit dependencies
    wait_partition >> extract_incremental >> transform >> load