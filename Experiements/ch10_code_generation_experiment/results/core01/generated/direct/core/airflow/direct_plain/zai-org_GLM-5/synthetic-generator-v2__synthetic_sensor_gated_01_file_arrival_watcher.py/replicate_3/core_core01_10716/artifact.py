"""
File Arrival Watcher DAG

Waits for a dated transaction file to arrive, validates its schema,
and loads the validated data into PostgreSQL.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.filesystem import FileSensor

import csv
import os

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='file_arrival_watcher',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    description='Wait for a dated transaction file to arrive, validate its schema, '
                'and load the validated data into PostgreSQL.',
) as dag:

    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='/data/incoming/transactions_{{ ds_nodash }}.csv',
        poke_interval=30,
        timeout=86400,
        mode='poke',
        fs_conn_id='fs_default',
    )

    def validate_schema(**context):
        """Validate the schema of the incoming transaction file."""
        file_path = f'/data/incoming/transactions_{context["ds_nodash"]}.csv'

        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")

        with open(file_path, 'r') as f:
            reader = csv.reader(f)
            header = next(reader)

            # Assumed expected columns for transaction data
            # Adjust these based on actual schema requirements
            expected_columns = ['transaction_id', 'date', 'amount', 'description']

            for col in expected_columns:
                if col not in header:
                    raise ValueError(f"Missing expected column: {col}")

            context['ti'].xcom_push(key='schema_validation_result', value='valid')

        return 'valid'

    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema,
    )

    def load_db(**context):
        """Load validated transaction data into PostgreSQL."""
        file_path = f'/data/incoming/transactions_{context["ds_nodash"]}.csv'

        postgres_hook = PostgresHook(postgres_conn_id='postgres_default')

        with open(file_path, 'r') as f:
            reader = csv.DictReader(f)
            rows = list(reader)

            if rows:
                columns = list(rows[0].keys())
                postgres_hook.insert_rows(
                    table='public.transactions',
                    rows=[tuple(row.values()) for row in rows],
                    target_fields=columns,
                )

        return 'loaded'

    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db,
    )

    # Define task dependencies
    wait_for_file >> validate_schema >> load_db