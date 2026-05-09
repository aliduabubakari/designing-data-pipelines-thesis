from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="synthetic_generator_v2__synthetic_sensor_gated_01_file_arrival_watcher",
    dag_display_name="file_arrival_watcher",
    description="Wait for a dated transaction file to arrive, validate its schema, and load the validated data into PostgreSQL",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["synthetic-generator-v2", "sensor-gated", "file-processing"],
) as dag:
    
    def validate_file_schema(**context):
        """Validate the schema of the incoming transaction file."""
        file_path = f"/data/incoming/transactions_{context['ds_nodash']}.csv"
        
        # Basic schema validation - check if file exists and has expected columns
        try:
            df = pd.read_csv(file_path)
            
            # Define expected columns (adjust as needed)
            expected_columns = ["transaction_id", "amount", "timestamp", "customer_id"]
            
            # Check if all expected columns are present
            missing_columns = set(expected_columns) - set(df.columns)
            if missing_columns:
                raise ValueError(f"Missing required columns: {missing_columns}")
            
            # Check if dataframe has data
            if df.empty:
                raise ValueError("File is empty")
            
            # Additional validation checks can be added here
            print(f"Schema validation passed for {file_path}")
            print(f"Found {len(df)} records")
            
            return True
            
        except Exception as e:
            print(f"Schema validation failed: {str(e)}")
            raise
    
    def load_to_postgres(**context):
        """Load validated transaction data into PostgreSQL."""
        file_path = f"/data/incoming/transactions_{context['ds_nodash']}.csv"
        
        # Database connection parameters
        db_params = {
            "host": "localhost",
            "port": 5432,
            "database": "airflow",  # Default database name
            "user": "airflow",      # Default user
            "password": "airflow"   # Default password
        }
        
        try:
            # Read the validated CSV file
            df = pd.read_csv(file_path)
            
            # Connect to PostgreSQL
            conn = psycopg2.connect(**db_params)
            cursor = conn.cursor()
            
            # Create table if it doesn't exist
            create_table_query = """
            CREATE TABLE IF NOT EXISTS public.transactions (
                transaction_id VARCHAR(255) PRIMARY KEY,
                amount DECIMAL(10, 2),
                timestamp TIMESTAMP,
                customer_id VARCHAR(255),
                processed_date DATE
            );
            """
            cursor.execute(create_table_query)
            
            # Insert data
            insert_query = """
            INSERT INTO public.transactions (transaction_id, amount, timestamp, customer_id, processed_date)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (transaction_id) DO NOTHING;
            """
            
            # Add processed_date column
            df["processed_date"] = context["ds"]
            
            # Prepare data for insertion
            data_to_insert = [
                (row["transaction_id"], row["amount"], row["timestamp"], row["customer_id"], row["processed_date"])
                for _, row in df.iterrows()
            ]
            
            # Execute batch insert
            cursor.executemany(insert_query, data_to_insert)
            
            # Commit the transaction
            conn.commit()
            
            print(f"Successfully loaded {len(df)} records to public.transactions")
            
        except Exception as e:
            print(f"Failed to load data to PostgreSQL: {str(e)}")
            if conn:
                conn.rollback()
            raise
        finally:
            if cursor:
                cursor.close()
            if conn:
                conn.close()
    
    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath="/data/incoming/transactions_{{ ds_nodash }}.csv",
        poke_interval=30,
        timeout=86400,
        mode="poke",
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    validate_schema = PythonOperator(
        task_id="validate_schema",
        python_callable=validate_file_schema,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    load_db = PythonOperator(
        task_id="load_db",
        python_callable=load_to_postgres,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Define task dependencies
    wait_for_file >> validate_schema >> load_db