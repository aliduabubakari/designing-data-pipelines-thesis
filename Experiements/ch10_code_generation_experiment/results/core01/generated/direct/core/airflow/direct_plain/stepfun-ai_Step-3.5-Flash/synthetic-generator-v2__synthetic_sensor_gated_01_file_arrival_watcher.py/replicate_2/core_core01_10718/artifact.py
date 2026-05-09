from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5)
}

def validate_schema_func(**context):
    """Validate CSV schema - placeholder implementation."""
    ds_nodash = context['ds_nodash']
    file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
    
    # Read CSV to check basic structure
    df = pd.read_csv(file_path)
    
    # Basic validation: check for expected columns (placeholder rules)
    expected_columns = {'id', 'amount', 'transaction_date'}
    if not expected_columns.issubset(set(df.columns)):
        missing = expected_columns - set(df.columns)
        raise ValueError(f"Missing required columns: {missing}")
    
    # Check for nulls in key columns (placeholder rule)
    if df[['id', 'amount']].isnull().any().any():
        raise ValueError("Null values found in required columns")
    
    return True

def load_db_func(**context):
    """Load validated CSV data into PostgreSQL."""
    ds_nodash = context['ds_nodash']
    file_path = f"/data/incoming/transactions_{ds_nodash}.csv"
    
    # Read CSV
    df = pd.read_csv(file_path)
    
    # Get PostgreSQL connection
    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    
    # Create table if not exists (placeholder schema)
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS public.transactions (
        id INTEGER PRIMARY KEY,
        amount DECIMAL(10,2),
        transaction_date DATE,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
    """
    
    # Load data using COPY for efficiency
    copy_sql = """
    COPY public.transactions (id, amount, transaction_date)
    FROM STDIN WITH CSV HEADER
    """
    
    with conn.cursor() as cur:
        cur.execute(create_table_sql)
        conn.commit()
        
        # Convert DataFrame to CSV string for COPY
        from io import StringIO
        output = StringIO()
        df.to_csv(output, index=False, header=True)
        output.seek(0)
        
        cur.copy_expert(copy_sql, output)
        conn.commit()
    
    conn.close()
    return True

with DAG(
    'file_arrival_watcher',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['sensor_gated', 'file_watcher']
) as dag:
    
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath="/data/incoming/transactions_{{ ds_nodash }}.csv",
        poke_interval=30,
        timeout=86400,
        mode='poke',
        fs_conn_id='fs_default'
    )
    
    validate_schema = PythonOperator(
        task_id='validate_schema',
        python_callable=validate_schema_func,
        provide_context=True
    )
    
    load_db = PythonOperator(
        task_id='load_db',
        python_callable=load_db_func,
        provide_context=True
    )
    
    wait_for_file >> validate_schema >> load_db