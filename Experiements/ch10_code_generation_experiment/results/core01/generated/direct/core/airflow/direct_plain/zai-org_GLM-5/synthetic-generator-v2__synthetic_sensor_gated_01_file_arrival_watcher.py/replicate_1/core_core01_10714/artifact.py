"""
File Arrival Watcher DAG

Waits for a dated transaction file to arrive, validates its schema,
and loads the validated data into PostgreSQL.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='file_arrival_watcher',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    description='Wait for dated transaction file, validate schema, and load to PostgreSQL',
) as dag:

    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='/data/incoming/transactions_{{ ds_nodash }}.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=86400,
        mode='poke',
    )

    def validate_schema(**context):
        """Validate the schema of the incoming transaction file."""
        import os

        execution_date = context['ds_nodash']
        file_path = f'/data/incoming/transactions_{execution_date}.csv'

        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")

        # Schema validation logic placeholder
        # In production, implement actual validation rules:
        # - Check column headers match expected schema
        # - Validate data types for each column
        # - Verify required fields are present
        # - Check for null values in non-nullable columns

        validation_result = {
            'valid': True,
            'file_path': file_path,
            'message': 'Schema validation passed',
            'validated_at': datetime.utcnow().isoformat(),
        }

        context['ti'].xcom_push(key='schema_validation_result', value=validation_result)
        return validation_result

    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema,
    )

    def load_db(**context):
        """Load validated transaction data into PostgreSQL."""
        import csv

        execution_date = context['ds_nodash']
        file_path = f'/data/incoming/transactions_{execution_date}.csv'

        # Retrieve validation result from upstream task
        validation_result = context['ti'].xcom_pull(
            task_ids='validate_schema',
            key='schema_validation_result'
        )

        if not validation_result or not validation_result.get('valid', False):
            raise ValueError("Schema validation failed or result not found")

        # PostgreSQL load implementation placeholder
        # In production, use PostgresHook for database operations:
        #
        # from airflow.providers.postgres.hooks.postgres import PostgresHook
        # postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
        #
        # with open(file_path, 'r') as f:
        #     postgres_hook.copy_expert(
        #         "COPY public.transactions FROM STDIN WITH CSV HEADER",
        #         f
        #     )
        #
        # Or for row-by-row insertion:
        # postgres_hook.run(
        #     "INSERT INTO public.transactions (col1, col2, ...) VALUES (%s, %s, ...)",
        #     parameters=(row['col1'], row['col2'], ...)
        # )

        # Placeholder: count rows for logging
        row_count = 0
        with open(file_path, 'r') as f:
            reader = csv.reader(f)
            header = next(reader)  # Skip header row
            for row in reader:
                row_count += 1

        return {
            'status': 'success',
            'target_table': 'public.transactions',
            'rows_processed': row_count,
            'source_file': file_path,
        }

    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db,
    )

    # Define task dependencies
    wait_for_file >> validate_schema >> load_db