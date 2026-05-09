import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def extract_incremental():
    """
    Extract new orders from the ready partition.
    """
    # Implementation would connect to database_conn and extract data
    # For now, simulate extraction
    print("Extracting incremental orders data")
    # In production, this would return or store extracted_orders
    return "extracted_orders"

def transform(**context):
    """
    Transform the extracted orders dataset.
    """
    # Get extracted data from previous task
    ti = context['ti']
    extracted_data = ti.xcom_pull(task_ids='extract_incremental')
    print(f"Transforming data: {extracted_data}")
    # Apply transformation logic here
    transformed_data = f"transformed_{extracted_data}"
    return transformed_data

def load(**context):
    """
    Load transformed orders into the target fact table.
    """
    # Get transformed data from previous task
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform')
    print(f"Loading data into fact_orders: {transformed_data}")
    # Implementation would connect to database_conn and load data
    return "fact_orders"

with DAG(
    dag_id='database_partition_check_etl',
    default_args=default_args,
    description='Wait for daily orders partition, then extract, transform, and load incremental orders data',
    schedule_interval='@daily',
    catchup=False,
    tags=['orders_etl', 'sensor_gated'],
) as dag:

    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="""
            SELECT COUNT(*) 
            FROM information_schema.tables 
            WHERE table_name = 'orders' 
            AND table_schema = 'public'
            AND partition_name IS NOT NULL
        """,
        mode='poke',
        poke_interval=300,
        timeout=3600,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    extract_incremental_task = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    load_task = PythonOperator(
        task_id='load',
        python_callable=load,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    wait_partition >> extract_incremental_task >> transform_task >> load_task