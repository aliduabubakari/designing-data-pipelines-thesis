import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def ingest_vendor_a_func(**kwargs):
    # Simulate reading vendor A CSV file
    print("Ingesting vendor A data")
    return "vendor_a_data"

def ingest_vendor_b_func(**kwargs):
    # Simulate reading vendor B CSV file
    print("Ingesting vendor B data")
    return "vendor_b_data"

def ingest_vendor_c_func(**kwargs):
    # Simulate reading vendor C CSV file
    print("Ingesting vendor C data")
    return "vendor_c_data"

def cleanse_data_func(**kwargs):
    ti = kwargs['ti']
    vendor_a_data = ti.xcom_pull(task_ids='ingest_vendor_a')
    vendor_b_data = ti.xcom_pull(task_ids='ingest_vendor_b')
    vendor_c_data = ti.xcom_pull(task_ids='ingest_vendor_c')
    
    # Simulate data cleansing and normalization
    print(f"Cleansing data from vendors: {vendor_a_data}, {vendor_b_data}, {vendor_c_data}")
    return "cleansed_shipment_data"

def load_to_db_func(**kwargs):
    ti = kwargs['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_data')
    
    # Simulate database load operation
    print(f"Loading {cleansed_data} to PostgreSQL database")
    return "db_load_complete"

with DAG(
    'supply_chain_shipment_etl',
    default_args=default_args,
    description='Supply Chain Shipment ETL Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['supply_chain', 'etl'],
) as dag:

    ingest_vendor_a = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    ingest_vendor_b = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    ingest_vendor_c = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    cleanse_data = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    load_to_db = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    send_summary_email = EmailOperator(
        task_id='send_summary_email',
        to='recipient@example.com',  # Default recipient, should be configured properly
        subject='Supply Chain Shipment ETL Summary',
        html_content='The supply chain shipment ETL process has completed successfully.',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Set up dependencies
    [ingest_vendor_a, ingest_vendor_b, ingest_vendor_c] >> cleanse_data
    cleanse_data >> load_to_db
    load_to_db >> send_summary_email