import json
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def validate_schema_func(**context):
    """
    Validate the schema of the incoming CSV file.
    """
    ds_nodash = context['ds_nodash']
    file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
    
    try:
        df = pd.read_csv(file_path)
        required_columns = ['transaction_id', 'amount', 'date', 'customer_id']
        missing_columns = [col for col in required_columns if col not in df.columns]
        
        if missing_columns:
            raise ValueError(f"Missing required columns: {missing_columns}")
        
        validation_result = {
            'status': 'success',
            'message': 'Schema validation passed',
            'file_path': file_path,
            'row_count': len(df),
            'column_count': len(df.columns),
            'columns': list(df.columns)
        }
    except Exception as e:
        validation_result = {
            'status': 'failure',
            'message': str(e),
            'file_path': file_path
        }
        raise
    
    context['ti'].xcom_push(key='schema_validation_result', value=validation_result)
    return validation_result

def load_db_func(**context):
    """
    Load validated CSV data into PostgreSQL.
    """
    ds_nodash = context['ds_nodash']
    file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
    
    validation_result = context['ti'].xcom_pull(key='schema_validation_result', task_ids='validate_schema')
    
    if validation_result['status'] != 'success':
        raise ValueError(f"Schema validation failed: {validation_result['message']}")
    
    try:
        df = pd.read_csv(file_path)
        postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
        engine = postgres_hook.get_sqlalchemy_engine()
        
        df.to_sql(
            'transactions',
            engine,
            schema='public',
            if_exists='append',
            index=False,
            method='multi'
        )
        
        load_result = {
            'status': 'success',
            'message': f"Loaded {len(df)} rows into public.transactions",
            'file_path': file_path
        }
    except Exception as e:
        load_result = {
            'status': 'failure',
            'message': str(e),
            'file_path': file_path
        }
        raise
    
    context['ti'].xcom_push(key='load_result', value=load_result)
    return load_result

with DAG(
    dag_id='file_arrival_watcher',
    default_args=default_args,
    description='Wait for dated transaction file, validate schema, and load to PostgreSQL',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['synthetic', 'file_sensor', 'postgresql'],
) as dag:
    
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath="/data/incoming/transactions_{{ ds_nodash }}.csv",
        poke_interval=30,
        timeout=86400,
        mode='poke',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    wait_for_file >> validate_schema >> load_db