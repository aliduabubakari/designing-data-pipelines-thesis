from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.models import Variable
import pandas as pd
import psycopg2
from psycopg2 import sql

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def validate_schema_function(**kwargs):
    file_path = f"/data/incoming/transactions_{kwargs['ds_nodash']}.csv"
    try:
        df = pd.read_csv(file_path)
        # Placeholder for schema validation logic
        # Assuming validation passes if file exists and has expected columns
        expected_columns = ['column1', 'column2']  # Update with actual expected columns
        if list(df.columns) == expected_columns:
            return 'schema_validation_result_valid'
        else:
            raise ValueError("Schema validation failed")
    except Exception as e:
        raise e

def load_db_function(**kwargs):
    file_path = f"/data/incoming/transactions_{kwargs['ds_nodash']}.csv"
    try:
        conn = psycopg2.connect(
            host="localhost",
            port=5432,
            database="mydb",  # Update with actual database name
            user=Variable.get("postgres_user"),  # Set these variables in Airflow
            password=Variable.get("postgres_password")
        )
        cur = conn.cursor()
        df = pd.read_csv(file_path)
        # Placeholder for data loading logic
        for index, row in df.iterrows():
            cur.execute(
                "INSERT INTO public.transactions (column1, column2) VALUES (%s, %s)",
                (row['column1'], row['column2'])
            )
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        raise e

with DAG(
    'file_arrival_watcher',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['synthetic', 'sensor_gated'],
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
        provide_context=True,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_function,
        provide_context=True,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    wait_for_file >> validate_schema >> load_db