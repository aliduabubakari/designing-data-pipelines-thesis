from datetime import datetime, timedelta
import logging
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Constants and Configuration
FILE_PATH_TEMPLATE = "/data/incoming/transactions_{{ ds_nodash }}.csv"
POSTGRES_CONN_ID = "postgres_default"
TARGET_TABLE = "public.transactions"

def validate_schema_func(file_path, **kwargs):
    """
    Validates the schema of the incoming CSV file.
    In a real scenario, this would check column names and data types.
    """
    logging.info(f"Validating schema for file: {file_path}")
    try:
        # Using pandas to simulate schema validation
        df = pd.read_csv(file_path)
        
        # Example validation: Ensure required columns exist
        # For this implementation, we assume any valid CSV passes
        if df.empty:
            raise ValueError("The transaction file is empty.")
            
        logging.info("Schema validation successful.")
        return "success"
    except Exception as e:
        logging.error(f"Schema validation failed: {e}")
        raise

def load_db_func(file_path, **kwargs):
    """
    Loads the validated transaction data into PostgreSQL using PostgresHook.
    """
    logging.info(f"Loading data from {file_path} into {TARGET_TABLE}")
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    # Read the file
    df = pd.read_csv(file_path)
    
    # Use the hook to perform the load
    # Note: In production, one might use COPY command for better performance
    engine = pg_hook.get_sqlalchemy_engine()
    df.to_sql(
        name=TARGET_TABLE.split('.')[-1], 
        schema=TARGET_TABLE.split('.')[0], 
        con=engine, 
        if_exists='append', 
        index=False
    )
    logging.info("Data load completed successfully.")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher',
    default_args=default_args,
    description='Wait for a dated transaction file to arrive, validate its schema, and load the validated data into PostgreSQL.',
    schedule_interval='@daily',
    catchup=False,
    tags=['synthetic', 'file_watcher'],
) as dag:

    # 1. wait_for_file (Mechanism: wait_poll via FileSensor)
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath=FILE_PATH_TEMPLATE,
        poke_interval=30,
        timeout=86400,
        mode='poke',
    )

    # 2. validate_schema (Mechanism: python_callable)
    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_func,
        op_kwargs={'file_path': FILE_PATH_TEMPLATE},
    )

    # 3. load_db (Mechanism: python_callable using PostgresHook)
    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_func,
        op_kwargs={'file_path': FILE_PATH_TEMPLATE},
    )

    # Define Dependencies
    wait_for_file >> validate_schema >> load_db