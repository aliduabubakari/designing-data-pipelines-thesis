from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago
from datetime import timedelta
import pandas as pd
import psycopg2
from psycopg2 import sql

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def validate_schema_function(**context):
    file_path = f"/data/incoming/transactions_{context['ds_nodash']}.csv"
    
    # Basic schema validation - adjust according to actual requirements
    df = pd.read_csv(file_path)
    
    # Example validation: check required columns exist
    required_columns = ['transaction_id', 'amount', 'timestamp']  # Adjust as needed
    if not all(col in df.columns for col in required_columns):
        raise ValueError(f"Missing required columns. Expected: {required_columns}, Found: {list(df.columns)}")
    
    # Additional validation logic can be added here
    return "validation_passed"

def load_db_function(**context):
    file_path = f"/data/incoming/transactions_{context['ds_nodash']}.csv"
    
    # Connect to PostgreSQL
    conn = psycopg2.connect(
        host="localhost",
        port=5432,
        database="postgres",  # Adjust as needed
        user="postgres",      # Adjust as needed
        password="postgres"   # Adjust as needed
    )
    
    try:
        # Load CSV data into PostgreSQL
        df = pd.read_csv(file_path)
        
        # Example load implementation - adjust according to actual requirements
        with conn.cursor() as cur:
            # Create table if not exists (simplified example)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS public.transactions (
                    transaction_id VARCHAR(255),
                    amount DECIMAL,
                    timestamp TIMESTAMP
                )
            """)
            
            # Insert data
            for _, row in df.iterrows():
                cur.execute(
                    "INSERT INTO public.transactions (transaction_id, amount, timestamp) VALUES (%s, %s, %s)",
                    (row['transaction_id'], row['amount'], row['timestamp'])
                )
        
        conn.commit()
        
    finally:
        conn.close()

with DAG(
    'file_arrival_watcher',
    default_args=default_args,
    description='Wait for transaction file, validate schema, and load to PostgreSQL',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['sensor_gated', 'file_triggered'],
) as dag:

    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath="/data/incoming/transactions_{{ ds_nodash }}.csv",
        poke_interval=30,
        timeout=86400,
        mode='poke',
    )

    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_function,
        provide_context=True,
    )

    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_function,
        provide_context=True,
    )

    wait_for_file >> validate_schema >> load_db