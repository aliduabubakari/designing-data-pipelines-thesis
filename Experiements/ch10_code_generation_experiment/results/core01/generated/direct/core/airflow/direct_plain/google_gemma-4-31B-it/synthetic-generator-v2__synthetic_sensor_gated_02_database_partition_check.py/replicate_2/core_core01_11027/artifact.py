from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def extract_incremental_logic(**kwargs):
    """
    Extract new orders from the ready partition.
    Mechanism: python_callable (simulating extraction from database_conn)
    """
    print("Extracting incremental orders from the orders table partition...")
    # In a real scenario, this would use a Hook to fetch data
    # extracted_data = some_hook.get_records("SELECT * FROM orders WHERE ...")
    return "extracted_orders_dataset"

def transform_logic(**kwargs):
    """
    Transform the extracted orders dataset.
    Mechanism: python_callable
    """
    ti = kwargs['ti']
    extracted_data = ti.xcom_pull(task_ids='extract_incremental')
    print(f"Transforming data: {extracted_data}...")
    # Transformation logic here
    return "transformed_orders_dataset"

def load_logic(**kwargs):
    """
    Load transformed orders into the target fact table.
    Mechanism: python_callable (simulating load to database_conn)
    """
    ti = kwargs['ti']
    transformed_data = ti.xcom_pull(task_ids='transform')
    print(f"Loading {transformed_data} into fact_orders table...")
    # In a real scenario, this would use a Hook to insert data
    # some_hook.insert_rows("fact_orders", rows=transformed_data)

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_02_database_partition_check',
    name='database_partition_check_etl',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['orders_etl', 'sensor_gated'],
) as dag:

    # 1. wait_partition: Wait until the daily partition becomes available
    # Mechanism: wait_poll implemented via SqlSensor
    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        # SQL check to verify if the partition for the current execution date exists
        sql="SELECT COUNT(*) FROM information_schema.partitions WHERE table_name = 'orders' AND partition_date = '{{ ds }}';",
        timeout=3600,
        poke_interval=300,
        mode='poke',
    )

    # 2. extract_incremental: Extract new orders
    extract_incremental = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental_logic,
        provide_context=True,
    )

    # 3. transform: Transform the extracted dataset
    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_logic,
        provide_context=True,
    )

    # 4. load: Load into the target fact table
    load = PythonOperator(
        task_id='load',
        python_callable=load_logic,
        provide_context=True,
    )

    # Define the pipeline topology
    wait_partition >> extract_incremental >> transform >> load