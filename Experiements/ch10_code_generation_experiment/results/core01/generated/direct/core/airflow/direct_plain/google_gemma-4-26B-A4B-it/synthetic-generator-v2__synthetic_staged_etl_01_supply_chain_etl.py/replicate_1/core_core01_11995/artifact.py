from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator

# Default arguments based on pipeline description
default_args = {
    'owner': 'supply_chain_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def ingest_vendor_data(vendor_name: str):
    """
    Simulates ingesting raw shipment data from a specific vendor.
    In a real scenario, this might involve reading from S3, SFTP, or an API.
    """
    print(f"Starting ingestion for {vendor_name}...")
    # Logic to process vendor_x_shipments_YYYYMMDD.csv would go here
    print(f"Successfully ingested {vendor_name} data.")
    return f"{vendor_name}_data_artifact"

def cleanse_and_normalize_data(**kwargs):
    """
    Simulates cleansing, normalizing, validating, and enriching vendor shipment data.
    """
    # In a real DAG, we might pull XComs from the ingest tasks
    ti = kwargs['ti']
    vendor_a = ti.xcom_pull(task_ids='ingest_vendor_a')
    vendor_b = ti.xcom_pull(task_ids='ingest_vendor_b')
    vendor_c = ti.xcom_pull(task_ids='ingest_vendor_c')
    
    print(f"Processing artifacts: {vendor_a}, {vendor_b}, {vendor_c}")
    print("Performing SKU normalization and location enrichment...")
    print("Data validation complete.")
    return "cleansed_shipment_data"

def load_to_postgresql(**kwargs):
    """
    Simulates loading the processed shipment data into the PostgreSQL inventory database.
    """
    ti = kwargs['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_data')
    
    print(f"Connecting to PostgreSQL inventory database...")
    print(f"Loading {cleansed_data} into inventory tables...")
    print("Database load complete.")
    return "db_load_complete"

with DAG(
    dag_id='supply_chain_shipment_etl',
    default_args=default_args,
    description='Ingest shipment extracts from three vendors, cleanse and normalize them, and load into inventory DB',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['supply_chain', 'etl', 'staged_etl'],
) as dag:

    # 1. Ingest Vendor A
    ingest_vendor_a = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_data,
        op_kwargs={'vendor_name': 'vendor_a'},
    )

    # 2. Ingest Vendor B
    ingest_vendor_b = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_data,
        op_kwargs={'vendor_name': 'vendor_b'},
    )

    # 3. Ingest Vendor C
    ingest_vendor_c = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_data,
        op_kwargs={'vendor_name': 'vendor_c'},
    )

    # 4. Cleanse and Normalize
    cleanse_data = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_and_normalize_data,
    )

    # 5. Load to DB
    load_to_db = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_postgresql,
    )

    # 6. Send Summary Notification
    # Using EmailOperator as the mechanism for 'notification'
    send_summary_email = EmailOperator(
        task_id='send_summary_email',
        to='supply_chain_ops@example.com',
        subject='Supply Chain Shipment ETL - Daily Summary',
        html_content='''
            <h3>Supply Chain Shipment ETL Summary</h3>
            <p>The daily shipment ETL process has completed successfully.</p>
            <p><b>Status:</b> Success</p>
            <p><b>Timestamp:</b> {{ ts }}</p>
        ''',
    )

    # Define Dependencies
    # Parallel ingest tasks fan into the cleanse task
    [ingest_vendor_a, ingest_vendor_b, ingest_vendor_c] >> cleanse_data
    
    # Linear tail: cleanse -> load -> notify
    cleanse_data >> load_to_db >> send_summary_email