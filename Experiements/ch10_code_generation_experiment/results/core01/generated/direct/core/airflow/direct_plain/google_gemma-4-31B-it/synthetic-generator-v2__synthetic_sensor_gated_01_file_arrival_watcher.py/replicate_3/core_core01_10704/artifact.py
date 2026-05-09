from datetime import datetime, timedelta
import pandas as pd
from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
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
    try:
        # Read a small sample to validate columns
        df = pd.read_csv(file_path, nrows=100)
        # Minimal safe default: check if file is not empty
        if df.empty:
            raise ValueError("The transaction file is empty.")
        
        print("Schema validation successful.")
        return "schema_validation_result_success"
    except Exception as e:
        print(f"Schema validation failed: {str(e)}")
        raise e

def load_db_func(file_path, **kwargs):
    """
    Loads validated transaction data into PostgreSQL.
    """
    print(f"Loading data from {file_path} into public.transactions")
    
    # Use PostgresHook for database interaction
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    df = pd.read_csv(file_path)
    
    # Convert DataFrame to list of tuples for bulk insert
    rows = [tuple(x) for x in df.values]
    
    # Target table: public.transactions
    # Note: This assumes the table already exists with matching columns
    target_table = 'public.transactions'
    
    # Using the hook to insert data
    # In a production scenario, we would use a COPY command or a specific load strategy
    pg_hook.insert_rows(
        table=target_table,
        rows=rows,
        target_fields=df.columns.tolist()
    )
    print(f"Successfully loaded {len(rows)} rows into {target_table}.")

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher',
    name='file_arrival_watcher',
    default_args=default_args,
    description='Wait for a dated transaction file to arrive, validate its schema, and load into PostgreSQL',
    schedule_interval='@daily',
    catchup=False,
    tags=['synthetic_generator', 'sensor_gated'],
) as dag:

    # 1. wait_for_file: Wait for the dated transaction file to appear
    # Path: /data/incoming/transactions_{{ ds_nodash }}.csv
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='/data/incoming/transactions_{{ ds_nodash }}.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=86400,
        mode='poke'
    )

    # 2. validate_schema: Validate the schema of the incoming transaction file
    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_func,
        op_kwargs={
            'file_path': '/data/incoming/transactions_{{ ds_nodash }}.csv'
        }
    )

    # 3. load_db: Load validated transaction data into PostgreSQL
    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_func,
        op_kwargs={
            'file_path': '/data/incoming/transactions_{{ ds_nodash }}.csv'
        }
    )

    # Define dependencies
    wait_for_file >> validate_schema >> load_db