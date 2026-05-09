from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator

# Default arguments based on pipeline description
default_args = {
    'owner': 'supply_chain_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def ingest_vendor_a_func(**kwargs):
    """Ingest raw shipment data from vendor A."""
    print("Ingesting vendor_a_shipments_20240115.csv")
    # Logic to process vendor_a_shipments_20240115.csv -> vendor_a_data
    return "vendor_a_data"

def ingest_vendor_b_func(**kwargs):
    """Ingest raw shipment data from vendor B."""
    print("Ingesting vendor_b_shipments_20240115.csv")
    # Logic to process vendor_b_shipments_20240115.csv -> vendor_b_data
    return "vendor_b_data"

def ingest_vendor_c_func(**kwargs):
    """Ingest raw shipment data from vendor C."""
    print("Ingesting vendor_c_shipments_20240115.csv")
    # Logic to process vendor_c_shipments_20240115.csv -> vendor_c_data
    return "vendor_c_data"

def cleanse_data_func(**kwargs):
    """Cleanse, normalize, validate, and enrich the vendor shipment data."""
    # Pulling data from upstream tasks (simulated via XCom)
    ti = kwargs['ti']
    v_a = ti.xcom_pull(task_ids='ingest_vendor_a')
    v_b = ti.xcom_pull(task_ids='ingest_vendor_b')
    v_c = ti.xcom_pull(task_ids='ingest_vendor_c')
    
    print(f"Cleansing data from: {v_a}, {v_b}, {v_c}")
    print("Performing SKU normalization and location enrichment...")
    # Logic to produce cleansed_shipment_data
    return "cleansed_shipment_data"

def load_to_db_func(**kwargs):
    """Load the processed shipment data into the PostgreSQL inventory database."""
    ti = kwargs['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_data')
    
    print(f"Loading {cleansed_data} into PostgreSQL inventory database.")
    # Logic to execute SQL against PostgreSQL
    return "db_load_complete"

with DAG(
    dag_id='supply_chain_shipment_etl',
    default_args=default_args,
    description='Ingest shipment extracts from three vendors, cleanse and normalize them, and load into inventory database.',
    schedule_interval='@daily',
    catchup=False,
    tags=['supply_chain', 'etl'],
) as dag:

    ingest_vendor_a = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a_func,
    )

    ingest_vendor_b = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b_func,
    )

    ingest_vendor_c = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c_func,
    )

    cleanse_data = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data_func,
    )

    load_to_db = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db_func,
    )

    send_summary_email = EmailOperator(
        task_id='send_summary_email',
        to='supply_chain_ops@example.com',
        subject='Supply Chain Shipment ETL Summary',
        html_content='''<h3>ETL Job Completed Successfully</h3>
                        <p>The shipment data has been ingested, cleansed, and loaded into the inventory database.</p>''',
    )

    # Define dependencies
    # Parallel vendor ingests fan into one transform stage
    [ingest_vendor_a, ingest_vendor_b, ingest_vendor_c] >> cleanse_data
    
    # Linear load-and-notify tail
    cleanse_data >> load_to_db >> send_summary_email