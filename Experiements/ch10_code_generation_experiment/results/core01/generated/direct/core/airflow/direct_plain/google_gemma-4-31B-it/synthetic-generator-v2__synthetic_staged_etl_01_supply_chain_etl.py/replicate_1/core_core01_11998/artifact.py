from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Mock functions to simulate the business logic described in the pipeline
def ingest_vendor_a(**kwargs):
    print("Ingesting raw shipment data from vendor_a_shipments_20240115.csv")
    # Logic to read CSV and return vendor_a_data
    return "vendor_a_data"

def ingest_vendor_b(**kwargs):
    print("Ingesting raw shipment data from vendor_b_shipments_20240115.csv")
    # Logic to read CSV and return vendor_b_data
    return "vendor_b_data"

def ingest_vendor_c(**kwargs):
    print("Ingesting raw shipment data from vendor_c_shipments_20240115.csv")
    # Logic to read CSV and return vendor_c_data
    return "vendor_c_data"

def cleanse_data(**kwargs):
    ti = kwargs['ti']
    # Pulling data from the three parallel ingest tasks
    data_a = ti.xcom_pull(task_ids='ingest_vendor_a')
    data_b = ti.xcom_pull(task_ids='ingest_vendor_b')
    data_c = ti.xcom_pull(task_ids='ingest_vendor_c')
    
    print(f"Cleansing and normalizing data from: {data_a}, {data_b}, {data_c}")
    print("Performing SKU normalization and location enrichment...")
    # Logic to normalize and enrich data
    return "cleansed_shipment_data"

def load_to_db(**kwargs):
    ti = kwargs['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_data')
    print(f"Loading {cleansed_data} into PostgreSQL inventory database")
    # Logic to execute SQL load into the inventory database
    return "db_load_complete"

# DAG Definition
with DAG(
    dag_id='synthetic-generator-v2__synthetic_staged_etl_01_supply_chain_etl',
    name='supply_chain_shipment_etl',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['supply_chain', 'staged_etl'],
) as dag:

    # 1. Ingest Vendor A
    ingest_vendor_a = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a,
    )

    # 2. Ingest Vendor B
    ingest_vendor_b = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b,
    )

    # 3. Ingest Vendor C
    ingest_vendor_c = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c,
    )

    # 4. Cleanse and Normalize Data
    cleanse_data = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data,
    )

    # 5. Load to Database
    load_to_db = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
    )

    # 6. Send Summary Email
    send_summary_email = EmailOperator(
        task_id='send_summary_email',
        to='supply_chain_ops@example.com',
        subject='Supply Chain Shipment ETL Summary',
        html_content='The daily shipment ETL process has completed successfully and data is loaded into the inventory database.',
    )

    # Define Dependencies
    # Parallel Ingests -> Cleanse -> Load -> Notify
    [ingest_vendor_a, ingest_vendor_b, ingest_vendor_c] >> cleanse_data >> load_to_db >> send_summary_email