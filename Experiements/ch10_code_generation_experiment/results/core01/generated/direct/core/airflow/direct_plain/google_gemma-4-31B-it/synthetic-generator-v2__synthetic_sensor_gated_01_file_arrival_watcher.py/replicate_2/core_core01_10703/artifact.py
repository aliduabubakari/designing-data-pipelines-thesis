import os
from datetime import datetime, timedelta
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Default arguments as per pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def validate_schema_func(file_path, **kwargs):
    """
    Validates the schema of the incoming transaction file.
    """
    print(f"Validating schema for file: {file_path}")
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")
    
    # Minimal safe default: Read header and check if file is not empty
    df = pd.read_csv(file_path, nrows=0)
    if df.columns.empty:
        raise ValueError("Schema validation failed: File has no columns.")
    
    print("Schema validation successful.")
    return "schema_validation_result_success"

def load_db_func(file_path, **kwargs):
    """
    Loads validated transaction data into PostgreSQL.
    """
    print(f"Loading data from {file_path} into public.transactions")
    
    # Use PostgresHook to interact with the database
    # Connection ID 'postgres_default' is assumed to be configured in Airflow
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Read CSV data
    df = pd.read_csv(file_path)
    
    # Load data using the hook's insert_rows method or a custom SQL copy
    # For simplicity and reliability in a generic script, we use the hook's engine
    engine = pg_hook.get_sqlalchemy_engine()
    df.to_sql('transactions', engine, schema='public', if_exists='append', index=False)
    
    print("Data successfully loaded into public.transactions")

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher',
    default_args=default_args,
    description='Wait for a dated transaction file to arrive, validate its schema, and load into PostgreSQL',
    schedule_interval='@daily',
    catchup=False,
    tags=['synthetic_generator', 'sensor_gated'],
) as dag:

    # Templated path for the transaction file
    FILE_PATH = '/data/incoming/transactions_{{ ds_nodash }}.csv'

    # 1. wait_for_file: Wait for the dated transaction file to appear
    # Mechanism: wait_poll (implemented via FileSensor)
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath=FILE_PATH,
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=86400,
        mode='poke',
    )

    # 2. validate_schema: Validate the schema of the incoming transaction file
    # Mechanism: python_callable
    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_func,
        op_kwargs={'file_path': FILE_PATH},
    )

    # 3. load_db: Load validated transaction data into PostgreSQL
    # Mechanism: python_callable (utilizing PostgresHook)
    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_func,
        op_kwargs={'file_path': FILE_PATH},
    )

    # Define dependencies
    wait_for_file >> validate_schema >> load_db