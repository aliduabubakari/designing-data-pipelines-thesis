from datetime import datetime, timedelta
import os
import pandas as pd
from sqlalchemy import create_engine

from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def validate_schema_callable(**context):
    ds_nodash = context['ds_nodash']
    file_path = f'/data/incoming/transactions_{ds_nodash}.csv'
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")
    df = pd.read_csv(file_path)
    if df.empty:
        raise ValueError("Validation failed: File is empty.")
    return {'schema_validation_result': 'passed'}

def load_db_callable(**context):
    ds_nodash = context['ds_nodash']
    file_path = f'/data/incoming/transactions_{ds_nodash}.csv'
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")
    df = pd.read_csv(file_path)
    engine = create_engine('postgresql://user:password@localhost:5432/target_db')
    df.to_sql('transactions', schema='public', con=engine, if_exists='append', index=False)
    return {'load_status': 'success'}

with DAG(
    dag_id='file_arrival_watcher',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['batch', 'sensor_gated'],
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
        python_callable=validate_schema_callable,
    )

    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_callable,
    )

    wait_for_file >> validate_schema >> load_db