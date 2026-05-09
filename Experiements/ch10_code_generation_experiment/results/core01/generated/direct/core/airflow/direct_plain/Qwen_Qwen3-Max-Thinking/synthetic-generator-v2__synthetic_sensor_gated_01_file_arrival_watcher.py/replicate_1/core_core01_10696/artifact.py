from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
import pandas as pd
from sqlalchemy import create_engine


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def validate_schema(**context):
    file_path = f"/data/incoming/transactions_{context['ds_nodash']}.csv"
    df = pd.read_csv(file_path)
    expected_columns = {'id', 'amount', 'timestamp', 'user_id'}
    actual_columns = set(df.columns)
    if not expected_columns.issubset(actual_columns):
        raise ValueError(f"Missing columns. Expected: {expected_columns}, Got: {actual_columns}")
    # Additional validation logic can be added here
    return "schema_valid"


def load_db(**context):
    file_path = f"/data/incoming/transactions_{context['ds_nodash']}.csv"
    df = pd.read_csv(file_path)
    engine = create_engine('postgresql://user:password@localhost:5432/mydb')
    df.to_sql('transactions', engine, schema='public', if_exists='append', index=False)


with DAG(
    'file_arrival_watcher',
    default_args=default_args,
    description='Wait for a dated transaction file to arrive, validate its schema, and load into PostgreSQL',
    schedule_interval='@daily',
    catchup=False,
    template_searchpath='/data/incoming',
) as dag:

    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='transactions_{{ ds_nodash }}.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=86400,
        mode='poke',
    )

    validate_schema_task = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema,
    )

    load_db_task = PythonOperator(
        task_id='load_db',
        python_callable=load_db,
    )

    wait_for_file >> validate_schema_task >> load_db_task