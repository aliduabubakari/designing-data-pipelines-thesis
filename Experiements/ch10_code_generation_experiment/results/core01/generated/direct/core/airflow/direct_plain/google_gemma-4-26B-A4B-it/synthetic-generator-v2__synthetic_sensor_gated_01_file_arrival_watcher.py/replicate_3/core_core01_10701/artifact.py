from datetime import datetime, timedelta
import logging
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Default arguments as per pipeline description
DEFAULT_ARGS = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def validate_schema_callable(file_path, **kwargs):
    """
    Validates the schema of the incoming transaction file.
    In a real scenario, this would check column names and data types.
    """
    logging.info(f"Validating schema for file: {file_path}")
    try:
        # Minimal safe implementation: check if file is readable and has expected columns
        df = pd.read_csv(file_path, nrows=5)
        # Example validation: ensure file is not empty
        if df.empty:
            raise ValueError("The transaction file is empty.")
        
        # Simulate validation result
        kwargs['ti'].xcom_push(key='schema_validation_result', value='SUCCESS')
        logging.info("Schema validation successful.")
        return 'SUCCESS'
    except Exception as e:
        logging.error(f"Schema validation failed: {e}")
        raise

def load_db_callable(file_path, **kwargs):
    """
    Loads validated transaction data into PostgreSQL using PostgresHook.
    """
    logging.info(f"Loading data from {file_path} into public.transactions")
    
    # Retrieve validation result from XCom
    validation_result = kwargs['ti'].xcom_pull(task_ids='validate_schema', key='schema_validation_result')
    if validation_result != 'SUCCESS':
        raise ValueError("Cannot load data: Schema validation failed.")

    # Use PostgresHook to interact with the database
    # Note: 'postgres_default' is the standard connection ID
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Load data into a DataFrame
    df = pd.read_csv(file_path)
    
    # Use the hook's method to insert data
    # In production, one might use COPY for performance, but insert_rows is standard for small/medium batches
    engine = pg_hook.get_sqlalchemy_engine()
    df.to_sql('transactions', con=engine, schema='public', if_exists='append', index=False)
    
    logging.info("Data load completed successfully.")

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher',
    default_args=DEFAULT_ARGS,
    description='Wait for a dated transaction file to arrive, validate its schema, and load the validated data into PostgreSQL.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['synthetic', 'file_watcher'],
) as dag:

    # 1. wait_for_file
    # Mechanism: wait_poll (FileSensor)
    # Note: Requires a File connection configured in Airflow (e.g., 'fs_default')
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='/data/incoming/transactions_{{ ds_nodash }}.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=86400,
        mode='poke'
    )

    # 2. validate_schema
    # Mechanism: python_callable
    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_callable,
        op_kwargs={'file_path': '/data/incoming/transactions_{{ ds_nodash }}.csv'},
    )

    # 3. load_db
    # Mechanism: python_callable (using PostgresHook)
    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_callable,
        op_kwargs={'file_path': '/data/incoming/transactions_{{ ds_nodash }}.csv'},
    )

    # Explicit dependencies
    wait_for_file >> validate_schema >> load_db