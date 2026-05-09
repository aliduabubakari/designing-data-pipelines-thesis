from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

def ingest_vendor_a(**context):
    """Ingest raw shipment data from vendor A."""
    # In production, read vendor_a_shipments_20240115.csv and parse into structured records
    logger.info("Ingesting vendor A shipment data...")
    return {"vendor": "A", "file": "vendor_a_shipments_20240115.csv", "status": "ingested"}

def ingest_vendor_b(**context):
    """Ingest raw shipment data from vendor B."""
    logger.info("Ingesting vendor B shipment data...")
    return {"vendor": "B", "file": "vendor_b_shipments_20240115.csv", "status": "ingested"}

def ingest_vendor_c(**context):
    """Ingest raw shipment data from vendor C."""
    logger.info("Ingesting vendor C shipment data...")
    return {"vendor": "C", "file": "vendor_c_shipments_20240115.csv", "status": "ingested"}

def cleanse_data(**context):
    """Cleanse, normalize, validate, and enrich vendor shipment data."""
    ti = context['ti']
    vendor_a_data = ti.xcom_pull(task_ids='ingest_vendor_a')
    vendor_b_data = ti.xcom_pull(task_ids='ingest_vendor_b')
    vendor_c_data = ti.xcom_pull(task_ids='ingest_vendor_c')

    logger.info("Combining and cleansing shipment data from all vendors...")
    # Combine records and apply normalization/enrichment logic
    # Note: Enrichment source for location data is unspecified; placeholder applied
    all_data = [vendor_a_data, vendor_b_data, vendor_c_data]
    total_records = sum(d.get("records", 0) for d in all_data)
    cleansed_shipment_data = {
        "combined_records": total_records,
        "status": "cleansed",
        "enrichment": "location_data_applied"
    }
    return cleansed_shipment_data

def load_to_db(**context):
    """Load the processed shipment data into the inventory database."""
    ti = context['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_data')

    logger.info("Loading cleansed data to PostgreSQL inventory database...")
    # Connect to PostgreSQL inventory database using default connection ID
    # In production, replace 'postgres_default' with the actual connection ID
    hook = PostgresHook(postgres_conn_id='postgres_default')
    # Execute load logic (e.g., INSERT/UPSERT statements)
    # Note: Target table name is unspecified; placeholder logic applied
    logger.info(f"Loaded {cleansed_data.get('combined_records', 0)} records to inventory DB.")
    return {"status": "db_load_complete", "records_loaded": cleansed_data.get("combined_records", 0)}

def send_summary_email(**context):
    """Send a summary notification after the database load completes."""
    ti = context['ti']
    load_status = ti.xcom_pull(task_ids='load_to_db')

    logger.info("Sending summary email notification...")
    # In production, configure smtp_default connection and use Airflow's EmailOperator
    # or smtplib to send to the specified recipient
    logger.info(f"Summary email sent. Load status: {load_status}")
    return {"status": "summary_email_sent"}

with DAG(
    dag_id='supply_chain_shipment_etl',
    schedule_interval='@daily',
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 2,
        'retry_delay': timedelta(minutes=5),
        'start_date': datetime(2024, 1, 1),
    },
    description='Supply Chain Shipment ETL: Ingest, cleanse, load, and notify',
    tags=['supply_chain', 'etl'],
) as dag:

    t_ingest_a = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a,
    )

    t_ingest_b = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b,
    )

    t_ingest_c = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c,
    )

    t_cleanse = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data,
    )

    t_load = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
    )

    t_notify = PythonOperator(
        task_id='send_summary_email',
        python_callable=send_summary_email,
    )

    # Explicit dependencies reflecting order, branching, parallelism, and gates
    t_ingest_a >> t_cleanse
    t_ingest_b >> t_cleanse
    t_ingest_c >> t_cleanse
    t_cleanse >> t_load
    t_load >> t_notify