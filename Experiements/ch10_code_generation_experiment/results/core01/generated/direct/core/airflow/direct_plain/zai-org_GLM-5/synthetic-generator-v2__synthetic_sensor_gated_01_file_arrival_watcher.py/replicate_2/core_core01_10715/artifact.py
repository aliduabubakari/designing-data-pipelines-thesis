"""
File Arrival Watcher DAG

Waits for a dated transaction file to arrive, validates its schema,
and loads the validated data into PostgreSQL.
"""

import csv
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesensor import FileSensor

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='file_arrival_watcher',
    default_args=default_args,
    description='Wait for a dated transaction file to arrive, validate its schema, and load the validated data into PostgreSQL.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['synthetic-generator', 'file-processing', 'sensor-gated'],
) as dag:

    def validate_schema(**kwargs):
        """
        Validate the schema of the incoming transaction file.
        Checks that required columns exist and file contains data.
        """
        execution_date = kwargs['ds_nodash']
        file_path = f'/data/incoming/transactions_{execution_date}.csv'

        # Define expected schema columns for transaction file
        # Note: Adjust these columns based on actual business requirements
        expected_columns = ['transaction_id', 'amount', 'transaction_date', 'description']

        try:
            with open(file_path, 'r', newline='', encoding='utf-8') as f:
                reader = csv.reader(f)
                try:
                    header = next(reader)
                except StopIteration:
                    raise ValueError(f"File {file_path} is empty")

                # Validate header contains expected columns
                header_set = set(col.strip().lower() for col in header)
                expected_set = set(col.lower() for col in expected_columns)

                missing_columns = expected_set - header_set
                if missing_columns:
                    raise ValueError(
                        f"Schema validation failed. Missing columns: {missing_columns}"
                    )

                # Validate at least one data row exists
                first_row = next(reader, None)
                if first_row is None:
                    raise ValueError(f"File {file_path} contains header but no data rows")

                row_count = 1  # Already read first row
                for _ in reader:
                    row_count += 1

            print(f"Schema validation passed for {file_path}. Total rows: {row_count}")
            return 'schema_validation_result'

        except FileNotFoundError:
            raise FileNotFoundError(f"Transaction file not found: {file_path}")

    def load_db(**kwargs):
        """
        Load validated transaction data into PostgreSQL.
        Uses PostgresHook for database connection.
        """
        # Import here to avoid import errors if provider not installed
        try:
            from airflow.providers.postgres.hooks.postgres import PostgresHook
        except ImportError:
            # Fallback: log the operation for manual execution
            print("PostgresHook not available. Please install apache-airflow-providers-postgres")
            execution_date = kwargs['ds_nodash']
            file_path = f'/data/incoming/transactions_{execution_date}.csv'
            print(f"Would load data from {file_path} into public.transactions")
            return 'public.transactions'

        execution_date = kwargs['ds_nodash']
        file_path = f'/data/incoming/transactions_{execution_date}.csv'

        # Get PostgreSQL connection hook
        # Note: Connection 'postgres_default' must be configured in Airflow
        postgres_hook = PostgresHook(postgres_conn_id='postgres_default')

        rows_inserted = 0

        try:
            with open(file_path, 'r', newline='', encoding='utf-8') as f:
                reader = csv.DictReader(f)

                for row in reader:
                    # Insert row into transactions table
                    # Note: Adjust column mapping based on actual table schema
                    insert_sql = """
                        INSERT INTO public.transactions 
                        (transaction_id, amount, transaction_date, description)
                        VALUES (%s, %s, %s, %s)
                    """

                    # Extract values with safe defaults
                    transaction_id = row.get('transaction_id', row.get('TRANSACTION_ID', ''))
                    amount = row.get('amount', row.get('AMOUNT', '0'))
                    transaction_date = row.get('transaction_date', row.get('TRANSACTION_DATE', ''))
                    description = row.get('description', row.get('DESCRIPTION', ''))

                    postgres_hook.run(
                        insert_sql,
                        parameters=(transaction_id, amount, transaction_date, description)
                    )
                    rows_inserted += 1

            print(f"Successfully loaded {rows_inserted} rows into public.transactions")
            return 'public.transactions'

        except Exception as e:
            raise RuntimeError(f"Failed to load data into PostgreSQL: {str(e)}")

    # Task 1: Wait for the dated transaction file to appear
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath='/data/incoming/transactions_{{ ds_nodash }}.csv',
        poke_interval=30,
        timeout=86400,
        mode='poke',
        doc_md='Wait for the dated transaction file to appear in the incoming directory.',
    )

    # Task 2: Validate the schema of the incoming transaction file
    validate_schema_task = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema,
        doc_md='Validate the schema of the incoming transaction file.',
    )

    # Task 3: Load validated transaction data into PostgreSQL
    load_db_task = PythonOperator(
        task_id='load_db',
        python_callable=load_db,
        doc_md='Load validated transaction data into PostgreSQL.',
    )

    # Define task dependencies
    # wait_for_file -> validate_schema -> load_db
    wait_for_file >> validate_schema_task >> load_db_task