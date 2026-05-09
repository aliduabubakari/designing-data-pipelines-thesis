import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz="UTC"),
    'retries': 2,
    'retry_delay': pendulum.duration(minutes=5),
    'catchup': False,
}

def extract_incremental(**context):
    """
    Extract new orders from the ready partition.
    Placeholder for actual extraction logic.
    """
    # In a real scenario, you would use the database connection
    # to query the orders table for the specific partition.
    # For example:
    # from airflow.hooks.base_hook import BaseHook
    # conn = BaseHook.get_connection('database_conn')
    # Use conn to establish a database connection and run query.
    print("Extracting incremental orders data.")
    # Simulate extracted data
    extracted_data = [{"order_id": 1, "amount": 100}]
    return extracted_data

def transform(**context):
    """
    Transform the extracted orders dataset.
    Placeholder for actual transformation logic.
    """
    ti = context['ti']
    extracted_data = ti.xcom_pull(task_ids='extract_incremental')
    print(f"Transforming {len(extracted_data)} orders.")
    # Simulate transformation
    transformed_data = [{"order_id": d["order_id"], "amount": d["amount"], "status": "processed"} for d in extracted_data]
    return transformed_data

def load(**context):
    """
    Load transformed orders into the target fact table.
    Placeholder for actual load logic.
    """
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform')
    print(f"Loading {len(transformed_data)} orders into fact_orders table.")
    # In a real scenario, you would use the database connection
    # to insert/update the fact_orders table.
    # For example:
    # from airflow.hooks.base_hook import BaseHook
    # conn = BaseHook.get_connection('database_conn')
    # Use conn to establish a database connection and perform insert.
    return f"Loaded {len(transformed_data)} rows."

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_02_database_partition_check',
    default_args=default_args,
    description='Wait for a daily orders-table partition, then extract, transform, and load incremental orders data.',
    schedule_interval='@daily',
    catchup=False,
    tags=['orders_etl', 'sensor_gated'],
) as dag:

    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="""
            SELECT 1
            FROM information_schema.tables
            WHERE table_name = 'orders'
            AND table_schema = 'public'
            -- This is a placeholder partition check.
            -- In a real scenario, adjust the SQL to check for the specific daily partition.
            -- For example, for a date-partitioned table, you might check:
            -- AND partition_name = 'orders_{{ ds_nodash }}'
        """,
        mode='poke',
        timeout=3600,
        poke_interval=300,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    extract_incremental_task = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    load_task = PythonOperator(
        task_id='load',
        python_callable=load,
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )

    wait_partition >> extract_incremental_task >> transform_task >> load_task