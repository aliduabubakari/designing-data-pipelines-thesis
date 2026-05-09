import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def ingest_vendor_a():
    """Simulate ingestion of vendor A shipment data."""
    import pandas as pd
    # In a real scenario, read from actual file path
    # df = pd.read_csv('vendor_a_shipments_20240115.csv')
    print("Ingesting vendor A shipment data")
    # Simulate data processing
    vendor_a_data = {'vendor': 'A', 'data': 'processed'}
    return vendor_a_data

def ingest_vendor_b():
    """Simulate ingestion of vendor B shipment data."""
    import pandas as pd
    # In a real scenario, read from actual file path
    # df = pd.read_csv('vendor_b_shipments_20240115.csv')
    print("Ingesting vendor B shipment data")
    # Simulate data processing
    vendor_b_data = {'vendor': 'B', 'data': 'processed'}
    return vendor_b_data

def ingest_vendor_c():
    """Simulate ingestion of vendor C shipment data."""
    import pandas as pd
    # In a real scenario, read from actual file path
    # df = pd.read_csv('vendor_c_shipments_20240115.csv')
    print("Ingesting vendor C shipment data")
    # Simulate data processing
    vendor_c_data = {'vendor': 'C', 'data': 'processed'}
    return vendor_c_data

def cleanse_data(**kwargs):
    """Clean, normalize, validate, and enrich vendor shipment data."""
    ti = kwargs['ti']
    
    # Pull data from upstream tasks
    vendor_a_data = ti.xcom_pull(task_ids='ingest_vendor_a')
    vendor_b_data = ti.xcom_pull(task_ids='ingest_vendor_b')
    vendor_c_data = ti.xcom_pull(task_ids='ingest_vendor_c')
    
    print(f"Cleansing data from vendors: {vendor_a_data['vendor']}, {vendor_b_data['vendor']}, {vendor_c_data['vendor']}")
    
    # Simulate data cleansing and normalization
    # In reality, this would involve:
    # - SKU normalization
    # - Location enrichment
    # - Data validation
    # - Merging datasets
    
    cleansed_data = {
        'status': 'cleansed',
        'records': 1000,  # Example count
        'timestamp': datetime.now().isoformat()
    }
    
    return cleansed_data

def load_to_db(**kwargs):
    """Load processed shipment data into inventory database."""
    ti = kwargs['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_data')
    
    print(f"Loading {cleansed_data['records']} records to PostgreSQL inventory database")
    
    # In a real implementation, this would:
    # 1. Connect to PostgreSQL database
    # 2. Create/update tables as needed
    # 3. Insert/update records
    # 4. Handle conflicts and errors
    
    # For demonstration, we'll just print the action
    print("Database load completed successfully")
    
    return {'status': 'success', 'loaded_records': cleansed_data['records']}

with DAG(
    dag_id='supply_chain_shipment_etl',
    default_args=default_args,
    description='ETL pipeline for supply chain shipment data from three vendors',
    schedule_interval='@daily',
    catchup=False,
    tags=['supply_chain', 'etl', 'shipment'],
) as dag:
    
    # Extract tasks (parallel)
    ingest_vendor_a_task = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    ingest_vendor_b_task = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    ingest_vendor_c_task = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Transform task
    cleanse_data_task = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Load task
    load_to_db_task = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Notification task
    send_summary_email_task = EmailOperator(
        task_id='send_summary_email',
        to='operations@example.com',  # Default recipient
        subject='Supply Chain Shipment ETL Completed Successfully',
        html_content="""
        <h3>Supply Chain Shipment ETL Summary</h3>
        <p>The daily shipment ETL pipeline has completed successfully.</p>
        <p><strong>Pipeline:</strong> supply_chain_shipment_etl</p>
        <p><strong>Execution Time:</strong> {{ execution_date }}</p>
        <p><strong>Status:</strong> All tasks completed successfully</p>
        <p>Please check the Airflow logs for detailed execution information.</p>
        """,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Set up dependencies
    [ingest_vendor_a_task, ingest_vendor_b_task, ingest_vendor_c_task] >> cleanse_data_task
    cleanse_data_task >> load_to_db_task
    load_to_db_task >> send_summary_email_task