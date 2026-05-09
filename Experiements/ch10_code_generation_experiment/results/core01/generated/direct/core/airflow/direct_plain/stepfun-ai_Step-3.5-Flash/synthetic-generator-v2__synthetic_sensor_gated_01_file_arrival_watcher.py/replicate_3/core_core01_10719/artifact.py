from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import csv

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5)
}

FILE_PATH_TEMPLATE = '/data/incoming/transactions_{{ ds_nodash }}.csv'

def validate_schema_function(**context):
    file_path = context['templates_dict']['file_path']
    expected_columns = ['id', 'amount', 'transaction_date', 'description']
    
    with open(file_path, 'r') as f:
        reader = csv.reader(f)
        header = next(reader)
    
    if header != expected_columns:
        raise ValueError(f"Schema validation failed. Expected columns: {expected_columns}, got: {header}")
    else:
        print("Schema validation passed.")

def load_db_function(**context):
    file_path = context['templates_dict']['file_path']
    hook = PostgresHook(postgres_conn_id='postgres_default')
    
    with open(file_path, 'rb') as f:
        hook.copy_expert(
            "COPY public.transactions FROM STDIN WITH CSV HEADER",
            f
        )

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['synthetic-generator-v2__synthetic_sensor_gated_01_file_arrival_watcher']
) as dag:
    
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath=FILE_PATH_TEMPLATE,
        poke_interval=30,
        timeout=86400,
        mode='poke'
    )
    
    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_function,
        templates_dict={'file_path': FILE_PATH_TEMPLATE}
    )
    
    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_function,
        templates_dict={'file_path': FILE_PATH_TEMPLATE}
    )
    
    wait_for_file >> validate_schema >> load_db