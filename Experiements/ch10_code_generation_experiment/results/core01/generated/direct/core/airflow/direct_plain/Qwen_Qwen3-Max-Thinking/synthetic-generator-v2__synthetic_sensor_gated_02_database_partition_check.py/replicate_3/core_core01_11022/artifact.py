from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql_sensor import SqlSensor

default_args = {
    'owner': 'data_engineering',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def extract_incremental_callable(**context):
    # Placeholder for actual extraction logic
    # Assumes connection 'database_conn' is configured in Airflow
    from airflow.hooks.dbapi import DbApiHook
    hook = DbApiHook(conn_id='database_conn')
    # Example query - adjust based on actual partitioning scheme (e.g., by date)
    execution_date = context['ds']
    query = f"SELECT * FROM orders WHERE partition_date = '{execution_date}';"
    records = hook.get_records(query)
    # In real use, this would write to XCom or a storage location
    return records

def transform_callable(**context):
    # Placeholder for transformation logic
    extracted_data = context['task_instance'].xcom_pull(task_ids='extract_incremental')
    # Example transformation: add a processed flag
    transformed = [{'processed': True, **record} for record in extracted_data] if extracted_data else []
    return transformed

def load_callable(**context):
    # Placeholder for load logic
    transformed_data = context['task_instance'].xcom_pull(task_ids='transform')
    # Would typically insert into fact_orders table via database connection
    if not transformed_data:
        raise ValueError("No data to load")
    # Actual implementation would use database connection to insert data
    return len(transformed_data)

with DAG(
    dag_id='database_partition_check_etl',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Wait for daily orders-table partition, then extract, transform, and load incremental orders data.',
    tags=['orders_etl', 'sensor_gated'],
) as dag:

    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="SELECT 1 FROM orders WHERE partition_date = '{{ ds }}' LIMIT 1;",
        timeout=3600,
        poke_interval=300,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    extract_incremental = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental_callable,
    )

    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_callable,
    )

    load = PythonOperator(
        task_id='load',
        python_callable=load_callable,
    )

    wait_partition >> extract_incremental >> transform >> load