import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
from pandas.api.types import is_numeric_dtype

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def validate_schema_function(**context):
    """
    Validate the schema of the incoming transaction file.
    This function checks for required columns and data types.
    """
    ds_nodash = context['ds_nodash']
    file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
    
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")
    
    try:
        df = pd.read_csv(file_path, nrows=100)
        
        required_columns = ['transaction_id', 'amount', 'timestamp', 'customer_id']
        missing_columns = [col for col in required_columns if col not in df.columns]
        
        if missing_columns:
            raise ValueError(f"Missing required columns: {missing_columns}")
        
        if not is_numeric_dtype(df['amount']):
            raise ValueError("Column 'amount' must be numeric")
        
        if not pd.api.types.is_datetime64_any_dtype(df['timestamp']):
            try:
                pd.to_datetime(df['timestamp'])
            except:
                raise ValueError("Column 'timestamp' must be convertible to datetime")
        
        if not is_numeric_dtype(df['customer_id']):
            raise ValueError("Column 'customer_id' must be numeric")
        
        validation_result = {
            'status': 'success',
            'message': f"Schema validation passed for {file_path}",
            'row_count': len(df),
            'columns': list(df.columns),
            'validation_time': datetime.now().isoformat()
        }
        
        context['ti'].xcom_push(key='schema_validation_result', value=validation_result)
        print(f"Validation successful: {validation_result}")
        
    except Exception as e:
        validation_result = {
            'status': 'failed',
            'message': str(e),
            'validation_time': datetime.now().isoformat()
        }
        context['ti'].xcom_push(key='schema_validation_result', value=validation_result)
        raise

def load_db_function(**context):
    """
    Load validated transaction data into PostgreSQL.
    """
    ds_nodash = context['ds_nodash']
    file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
    
    validation_result = context['ti'].xcom_pull(
        key='schema_validation_result',
        task_ids='validate_schema'
    )
    
    if validation_result['status'] != 'success':
        raise ValueError(f"Cannot load data: validation failed - {validation_result['message']}")
    
    try:
        postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
        
        df = pd.read_csv(file_path)
        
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
            'message': f"Successfully loaded {len(df)} rows into public.transactions",
            'load_time': datetime.now().isoformat(),
            'file_path': file_path
        }
        
        context['ti'].xcom_push(key='load_result', value=load_result)
        print(f"Load successful: {load_result}")
        
    except Exception as e:
        load_result = {
            'status': 'failed',
            'message': str(e),
            'load_time': datetime.now().isoformat()
        }
        context['ti'].xcom_push(key='load_result', value=load_result)
        raise

with DAG(
    dag_id='file_arrival_watcher',
    default_args=default_args,
    description='Wait for dated transaction file, validate schema, and load to PostgreSQL',
    schedule_interval='@daily',
    catchup=False,
    tags=['sensor_gated', 'batch', 'file_triggered'],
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
        python_callable=validate_schema_function,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_function,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    wait_for_file >> validate_schema >> load_db