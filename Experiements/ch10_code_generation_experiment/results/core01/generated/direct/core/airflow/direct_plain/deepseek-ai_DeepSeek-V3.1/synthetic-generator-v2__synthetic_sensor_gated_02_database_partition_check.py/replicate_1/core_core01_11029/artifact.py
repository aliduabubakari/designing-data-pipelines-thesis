from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.utils.retries import DEFAULT_RETRY_DELAY

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': DEFAULT_RETRY_DELAY,
    'email_on_failure': False,
    'email_on_retry': False
}

def extract_incremental(**kwargs):
    # Placeholder for extraction logic
    # Should connect to database_conn and extract new orders
    pass

def transform(**kwargs):
    # Placeholder for transformation logic
    # Should process extracted_orders into transformed_orders
    pass

def load(**kwargs):
    # Placeholder for loading logic
    # Should connect to database_conn and load into fact_orders
    pass

with DAG(
    'database_partition_check_etl',
    default_args=default_args,
    description='Wait for daily orders partition, then ETL incremental data',
    schedule_interval='@daily',
    catchup=False,
    tags=['orders_etl']
) as dag:

    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="SELECT 1 FROM orders WHERE partition_column = CURRENT_DATE",
        mode='poke',
        timeout=3600,
        poke_interval=300,
        retries=2,
        retry_delay=DEFAULT_RETRY_DELAY
    )

    extract_incremental = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental,
        retries=2,
        retry_delay=DEFAULT_RETRY_DELAY
    )

    transform = PythonOperator(
        task_id='transform',
        python_callable=transform,
        retries=2,
        retry_delay=DEFAULT_RETRY_DELAY
    )

    load = PythonOperator(
        task_id='load',
        python_callable=load,
        retries=2,
        retry_delay=DEFAULT_RETRY_DELAY
    )

    wait_partition >> extract_incremental >> transform >> load