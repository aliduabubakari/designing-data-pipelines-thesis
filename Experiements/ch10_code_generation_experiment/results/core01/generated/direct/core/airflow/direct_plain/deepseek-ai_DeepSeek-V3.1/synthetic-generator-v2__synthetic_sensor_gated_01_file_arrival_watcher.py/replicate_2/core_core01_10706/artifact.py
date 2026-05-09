from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago
import pandas as pd
import csv

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def validate_schema_function(**kwargs):
    file_path = f"/data/incoming/transactions_{kwargs['ds_nodash']}.csv"
    try:
        df = pd.read_csv(file_path)
        expected_columns = ['transaction_id', 'amount', 'date', 'customer_id']  # Example columns
        if list(df.columns) == expected_columns:
            return 'schema_validation_result_valid'
        else:
            raise ValueError("Schema validation failed: columns do not match expected schema.")
    except Exception as e:
        raise e

def load_db_function(**kwargs):
    file_path = f"/data/incoming/transactions_{kwargs['ds_nodash']}.csv"
    try:
        df = pd.read_csv(file_path)
        # Example: Load into PostgreSQL (assuming connection is set up in Airflow)
        # This is a placeholder; actual implementation would use PostgresHook or similar
        print(f"Loading data from {file_path} into PostgreSQL table public.transactions")
    except Exception as e:
        raise e

with DAG(
    'file_arrival_watcher',
    default_args=default_args,
    description='Wait for transaction file, validate schema, and load to PostgreSQL',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['file_sensor', 'postgresql'],
) as dag:

    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='/data/incoming/transactions_{{ ds_nodash }}.csv',
        poke_interval=30,
        timeout=86400,
        mode='poke',
    )

    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_function,
        provide_context=True,
    )

    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_function,
        provide_context=True,
    )

    wait_for_file >> validate_schema >> load_db