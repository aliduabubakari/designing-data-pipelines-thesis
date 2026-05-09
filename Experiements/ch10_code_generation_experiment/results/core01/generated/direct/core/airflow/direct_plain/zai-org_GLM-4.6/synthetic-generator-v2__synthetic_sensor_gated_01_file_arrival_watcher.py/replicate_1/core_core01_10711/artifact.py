from __future__ import annotations

import datetime
import os
import pandas as pd
from pathlib import Path

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime.datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="synthetic_generator_v2__synthetic_sensor_gated_01_file_arrival_watcher",
    dag_display_name="file_arrival_watcher",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["synthetic", "file-watcher", "sensor-gated"],
    description="Wait for a dated transaction file to arrive, validate its schema, and load the validated data into PostgreSQL.",
) as dag:
    
    def validate_file_schema(**context):
        """Validate the schema of the incoming transaction file."""
        file_path = f"/data/incoming/transactions_{context['ds_nodash']}.csv"
        
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")
        
        try:
            # Read CSV file
            df = pd.read_csv(file_path)
            
            # Basic schema validation - check for required columns
            required_columns = ['transaction_id', 'amount', 'timestamp', 'customer_id']
            missing_columns = [col for col in required_columns if col not in df.columns]
            
            if missing_columns:
                raise ValueError(f"Missing required columns: {missing_columns}")
            
            # Check data types
            if not pd.api.types.is_numeric_dtype(df['amount']):
                raise ValueError("Column 'amount' must be numeric")
            
            if not pd.api.types.is_datetime64_any_dtype(df['timestamp']):
                raise ValueError("Column 'timestamp' must be datetime")
            
            # Check for null values in critical columns
            if df['transaction_id'].isnull().any():
                raise ValueError("Column 'transaction_id' cannot contain null values")
            
            # Store validation result in XCom
            context["task_instance"].xcom_push(
                key="schema_validation_result",
                value={"status": "passed", "row_count": len(df)}
            )
            
            print(f"Schema validation passed for {file_path}. Found {len(df)} records.")
            
        except Exception as e:
            context["task_instance"].xcom_push(
                key="schema_validation_result",
                value={"status": "failed", "error": str(e)}
            )
            raise
    
    def load_to_postgres(**context):
        """Load validated transaction data into PostgreSQL."""
        file_path = f"/data/incoming/transactions_{context['ds_nodash']}.csv"
        
        # Get validation result from XCom
        validation_result = context["task_instance"].xcom_pull(
            task_ids="validate_schema",
            key="schema_validation_result"
        )
        
        if validation_result and validation_result.get("status") != "passed":
            raise ValueError("Cannot load data: schema validation failed")
        
        try:
            # Read the validated CSV file
            df = pd.read_csv(file_path)
            
            # Convert timestamp to proper datetime format
            df['timestamp'] = pd.to_datetime(df['timestamp'])
            
            # Connect to PostgreSQL
            postgres_hook = PostgresHook(postgres_conn_id="postgres_default")
            
            # Create table if it doesn't exist
            create_table_sql = """
            CREATE TABLE IF NOT EXISTS public.transactions (
                transaction_id VARCHAR(255) PRIMARY KEY,
                amount DECIMAL(15,2),
                timestamp TIMESTAMP,
                customer_id VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
            postgres_hook.run(create_table_sql)
            
            # Insert data using pandas to_sql
            engine = postgres_hook.get_sqlalchemy_engine()
            df.to_sql(
                name="transactions",
                con=engine,
                schema="public",
                if_exists="append",
                index=False,
                method="multi",
                chunksize=1000
            )
            
            print(f"Successfully loaded {len(df)} records to public.transactions table")
            
        except Exception as e:
            raise RuntimeError(f"Failed to load data to PostgreSQL: {str(e)}")
    
    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath="/data/incoming/transactions_{{ ds_nodash }}.csv",
        poke_interval=30,
        timeout=86400,
        mode="poke",
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
        soft_fail=False,
    )
    
    validate_schema = PythonOperator(
        task_id="validate_schema",
        python_callable=validate_file_schema,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    load_db = PythonOperator(
        task_id="load_db",
        python_callable=load_to_postgres,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Define task dependencies
    wait_for_file >> validate_schema >> load_db