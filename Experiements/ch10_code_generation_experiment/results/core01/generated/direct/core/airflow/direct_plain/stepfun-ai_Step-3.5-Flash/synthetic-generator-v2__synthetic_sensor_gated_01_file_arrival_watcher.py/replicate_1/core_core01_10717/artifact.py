from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def validate_schema_function(**context):
    file_path = context['templates_dict']['file_path']
    try:
        df = pd.read_csv(file_path, nrows=100)
        if df.empty:
            raise ValueError("File is empty or has no data rows")
        required_columns = ['transaction_id', 'amount', 'timestamp']
        if not all(col in df.columns for col in required_columns):
            missing = [col for col in required_columns if col not in df.columns]
            raise ValueError(f"Missing required columns: {missing}")
    except pd.errors.EmptyDataError:
        raise ValueError("File contains no data")
    except Exception as e:
        raise ValueError(f"Schema validation failed: {str(e)}")

def load_db_function(**context):
    file_path = context['templates_dict']['file_path']
    hook = PostgresHook(postgres_conn_id='postgres_default')
    engine = hook.get_sqlalchemy_engine()
    df = pd.read_csv(file_path)
    df.to_sql('transactions', engine, schema='public', if_exists='append', index=False)

with DAG(
    dag_id='file_arrival_watcher',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['sensor_gated', 'file_watcher']
) as dag:

    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='/data/incoming/transactions_{{ ds_nodash }}.csv',
        poke_interval=30,
        timeout=86400,
        mode='poke',
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_function,
        templates_dict={'file_path': '/data/incoming/transactions_{{ ds_nodash }}.csv'},
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_function,
        templates_dict={'file_path': '/data/incoming/transactions_{{ ds_nodash }}.csv'},
        retries=2,
        retry_delay=timedelta(minutes=5)
    )

    wait_for_file >> validate_schema >> load_db