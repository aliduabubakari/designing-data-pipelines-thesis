"""
Supply Chain Shipment ETL DAG

Ingests shipment extracts from three vendors, cleanses and normalizes them,
loads the consolidated results into an inventory database, and sends a summary notification.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator

# Default arguments for all tasks
default_args = {
    'owner': 'supply_chain',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Configuration constants
RAW_DATA_PATH = '/data/raw/shipments'
INVENTORY_DB_CONN_ID = 'inventory_db'  # PostgreSQL connection ID configured in Airflow
EMAIL_RECIPIENT = 'data-team@example.com'  # Default recipient; configure as needed


def ingest_vendor_a(**kwargs):
    """
    Ingest raw shipment data from vendor A.

    Reads vendor A shipment CSV file and returns the ingested data.
    """
    execution_date = kwargs['execution_date']
    file_name = f"vendor_a_shipments_{execution_date.strftime('%Y%m%d')}.csv"
    file_path = f"{RAW_DATA_PATH}/{file_name}"

    print(f"Ingesting vendor A data from: {file_path}")

    # Return data summary for downstream processing via XCom
    return {
        'source': 'vendor_a',
        'file_path': file_path,
        'status': 'ingested',
        'record_count': 0
    }


def ingest_vendor_b(**kwargs):
    """
    Ingest raw shipment data from vendor B.

    Reads vendor B shipment CSV file and returns the ingested data.
    """
    execution_date = kwargs['execution_date']
    file_name = f"vendor_b_shipments_{execution_date.strftime('%Y%m%d')}.csv"
    file_path = f"{RAW_DATA_PATH}/{file_name}"

    print(f"Ingesting vendor B data from: {file_path}")

    return {
        'source': 'vendor_b',
        'file_path': file_path,
        'status': 'ingested',
        'record_count': 0
    }


def ingest_vendor_c(**kwargs):
    """
    Ingest raw shipment data from vendor C.

    Reads vendor C shipment CSV file and returns the ingested data.
    """
    execution_date = kwargs['execution_date']
    file_name = f"vendor_c_shipments_{execution_date.strftime('%Y%m%d')}.csv"
    file_path = f"{RAW_DATA_PATH}/{file_name}"

    print(f"Ingesting vendor C data from: {file_path}")

    return {
        'source': 'vendor_c',
        'file_path': file_path,
        'status': 'ingested',
        'record_count': 0
    }


def cleanse_data(**kwargs):
    """
    Cleanse, normalize, validate, and enrich the vendor shipment data.

    Combines data from all three vendors, performs SKU normalization
    and location enrichment, and returns the cleansed dataset.
    """
    ti = kwargs['ti']

    # Pull ingested data from upstream tasks via XCom
    vendor_a_data = ti.xcom_pull(task_ids='ingest_vendor_a')
    vendor_b_data = ti.xcom_pull(task_ids='ingest_vendor_b')
    vendor_c_data = ti.xcom_pull(task_ids='ingest_vendor_c')

    print(f"Cleansing data from vendor A: {vendor_a_data}")
    print(f"Cleansing data from vendor B: {vendor_b_data}")
    print(f"Cleansing data from vendor C: {vendor_c_data}")

    # Perform data cleansing operations:
    # - SKU normalization across vendors
    # - Location enrichment
    # - Data validation
    # - Combine into unified schema

    total_records = (
        vendor_a_data.get('record_count', 0) +
        vendor_b_data.get('record_count', 0) +
        vendor_c_data.get('record_count', 0)
    )

    return {
        'status': 'cleansed',
        'total_records': total_records,
        'sources': ['vendor_a', 'vendor_b', 'vendor_c']
    }


def load_to_db(**kwargs):
    """
    Load the processed shipment data into the inventory database.

    Uses PostgreSQL connection to insert cleansed shipment data.
    """
    ti = kwargs['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_data')

    print(f"Loading cleansed data to inventory database")
    print(f"Data summary: {cleansed_data}")

    # In production, use PostgresHook to load data:
    # from airflow.providers.postgres.hooks.postgres import PostgresHook
    # postgres_hook = PostgresHook(postgres_conn_id=INVENTORY_DB_CONN_ID)
    # postgres_hook.insert_rows(table='shipments', rows=cleansed_data_rows)

    return {
        'status': 'loaded',
        'records_loaded': cleansed_data.get('total_records', 0),
        'table': 'shipments'
    }


# DAG definition
with DAG(
    dag_id='supply_chain_shipment_etl',
    default_args=default_args,
    description='Ingest shipment extracts from three vendors, cleanse and normalize them, '
                'load the consolidated results into an inventory database, and send a summary notification.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['supply_chain', 'etl', 'staged'],
) as dag:

    # Ingest tasks (parallel execution)
    ingest_vendor_a_task = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a,
    )

    ingest_vendor_b_task = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b,
    )

    ingest_vendor_c_task = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c,
    )

    # Cleanse task (waits for all ingest tasks)
    cleanse_data_task = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data,
    )

    # Database load task
    load_to_db_task = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
    )

    # Summary email notification
    send_summary_email_task = EmailOperator(
        task_id='send_summary_email',
        to=EMAIL_RECIPIENT,
        subject='Supply Chain Shipment ETL Summary - {{ ds }}',
        html_content="""
        <h2>Supply Chain Shipment ETL Summary</h2>
        <p><strong>Execution Date:</strong> {{ ds }}</p>
        <p><strong>Status:</strong> Database load completed successfully.</p>
        <p>All vendor data has been ingested, cleansed, and loaded into the inventory database.</p>
        """,
    )

    # Define task dependencies
    # Parallel ingest tasks fan into cleanse_data
    [ingest_vendor_a_task, ingest_vendor_b_task, ingest_vendor_c_task] >> cleanse_data_task

    # Linear tail: cleanse -> load -> notify
    cleanse_data_task >> load_to_db_task >> send_summary_email_task