import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'catchup': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def ingest_vendor_a(**kwargs):
    logging.info("Ingesting raw shipment data from vendor A: vendor_a_shipments_20240115.csv")
    # Implementation note: Read CSV, parse, and return structured data object
    return "vendor_a_data"

def ingest_vendor_b(**kwargs):
    logging.info("Ingesting raw shipment data from vendor B: vendor_b_shipments_20240115.csv")
    # Implementation note: Read CSV, parse, and return structured data object
    return "vendor_b_data"

def ingest_vendor_c(**kwargs):
    logging.info("Ingesting raw shipment data from vendor C: vendor_c_shipments_20240115.csv")
    # Implementation note: Read CSV, parse, and return structured data object
    return "vendor_c_data"

def cleanse_data(**kwargs):
    logging.info("Cleaning, normalizing, and validating vendor shipment data.")
    # Implementation note: Combine vendor_a_data, vendor_b_data, vendor_c_data
    # Apply SKU normalization and location enrichment logic
    return "cleansed_shipment_data"

def load_to_db(**kwargs):
    logging.info("Loading processed shipment data into the PostgreSQL inventory database.")
    # Implementation note: Connect to PostgreSQL using Airflow connection ID
    # Execute INSERT/UPSERT statements for the inventory table
    return "db_load_complete"

def send_summary_email(**kwargs):
    logging.info("Sending summary email notification for completed ETL run.")
    # Implementation note: Use Airflow EmailOperator or requests library to send email
    # to the specified recipient with the summary payload
    return "summary_email_sent"

with DAG(
    dag_id='supply_chain_shipment_etl',
    schedule_interval='@daily',
    default_args=default_args,
    catchup=False,
    tags=['supply_chain', 'etl', 'batch'],
    doc_md="""
    # Supply Chain Shipment ETL
    Ingests shipment extracts from three vendors, cleanses and normalizes them,
    loads consolidated results into an inventory database, and sends a summary notification.
    """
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

    t_cleansed = PythonOperator(
        task_id='cleansed_data',
        python_callable=cleansed_data,
    )

    t_load = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
    )

    t_notify = PythonOperator(
        task_id='send_summary_email',
        python_callable=send_summary_email,
    )

    t_ingest_a >> t_cleansed
    t_ingest_b >> t_cleansed
    t_ingest_c >> t_cleansed
    t_cleansed >> t_load
    t_load >> t_notify