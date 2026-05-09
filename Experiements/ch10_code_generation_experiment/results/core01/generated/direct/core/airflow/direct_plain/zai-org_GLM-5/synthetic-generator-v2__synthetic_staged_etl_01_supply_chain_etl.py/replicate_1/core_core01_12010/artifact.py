"""
Supply Chain Shipment ETL DAG

Ingests shipment extracts from three vendors, cleanses and normalizes them,
loads the consolidated results into an inventory database, and sends a summary notification.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email


# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def ingest_vendor_a(**context):
    """Ingest raw shipment data from vendor A."""
    execution_date = context['execution_date']
    file_name = f"vendor_a_shipments_{execution_date.strftime('%Y%m%d')}.csv"
    
    # Placeholder: Read and process vendor A shipment file
    # In production, implement actual file reading and parsing logic
    print(f"Ingesting vendor A shipment data from file: {file_name}")
    
    vendor_a_data = {
        'source': 'vendor_a',
        'file_name': file_name,
        'records': [],
        'ingestion_timestamp': execution_date.isoformat(),
    }
    
    context['ti'].xcom_push(key='vendor_a_data', value=vendor_a_data)
    return vendor_a_data


def ingest_vendor_b(**context):
    """Ingest raw shipment data from vendor B."""
    execution_date = context['execution_date']
    file_name = f"vendor_b_shipments_{execution_date.strftime('%Y%m%d')}.csv"
    
    # Placeholder: Read and process vendor B shipment file
    print(f"Ingesting vendor B shipment data from file: {file_name}")
    
    vendor_b_data = {
        'source': 'vendor_b',
        'file_name': file_name,
        'records': [],
        'ingestion_timestamp': execution_date.isoformat(),
    }
    
    context['ti'].xcom_push(key='vendor_b_data', value=vendor_b_data)
    return vendor_b_data


def ingest_vendor_c(**context):
    """Ingest raw shipment data from vendor C."""
    execution_date = context['execution_date']
    file_name = f"vendor_c_shipments_{execution_date.strftime('%Y%m%d')}.csv"
    
    # Placeholder: Read and process vendor C shipment file
    print(f"Ingesting vendor C shipment data from file: {file_name}")
    
    vendor_c_data = {
        'source': 'vendor_c',
        'file_name': file_name,
        'records': [],
        'ingestion_timestamp': execution_date.isoformat(),
    }
    
    context['ti'].xcom_push(key='vendor_c_data', value=vendor_c_data)
    return vendor_c_data


def cleanse_data(**context):
    """Cleanse, normalize, validate, and enrich vendor shipment data."""
    ti = context['ti']
    
    # Pull ingested data from all three vendor tasks
    vendor_a_data = ti.xcom_pull(task_ids='ingest_vendor_a', key='vendor_a_data')
    vendor_b_data = ti.xcom_pull(task_ids='ingest_vendor_b', key='vendor_b_data')
    vendor_c_data = ti.xcom_pull(task_ids='ingest_vendor_c', key='vendor_c_data')
    
    print("Starting data cleansing and normalization")
    print(f"Vendor A records: {len(vendor_a_data.get('records', []))}")
    print(f"Vendor B records: {len(vendor_b_data.get('records', []))}")
    print(f"Vendor C records: {len(vendor_c_data.get('records', []))}")
    
    # Placeholder: Implement SKU normalization and location enrichment
    # In production, apply transformation logic:
    # - Standardize SKU formats across vendors
    # - Enrich with location data from reference source
    # - Validate data quality
    # - Deduplicate records
    
    cleansed_shipment_data = {
        'vendor_a': vendor_a_data,
        'vendor_b': vendor_b_data,
        'vendor_c': vendor_c_data,
        'status': 'cleansed',
        'total_records': (
            len(vendor_a_data.get('records', [])) +
            len(vendor_b_data.get('records', [])) +
            len(vendor_c_data.get('records', []))
        ),
        'processing_timestamp': context['execution_date'].isoformat(),
    }
    
    ti.xcom_push(key='cleansed_shipment_data', value=cleansed_shipment_data)
    return cleansed_shipment_data


def load_to_db(**context):
    """Load processed shipment data into the inventory database."""
    ti = context['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_data', key='cleansed_shipment_data')
    
    # Placeholder: Load data to PostgreSQL inventory database
    # In production, use PostgresHook:
    # from airflow.providers.postgres.hooks.postgres import PostgresHook
    # postgres_hook = PostgresHook(postgres_conn_id='inventory_db')
    # postgres_hook.insert_rows(table='inventory_shipments', rows=records)
    
    print(f"Loading cleansed shipment data to inventory database")
    print(f"Total records to load: {cleansed_data.get('total_records', 0)}")
    
    db_load_complete = {
        'status': 'loaded',
        'records_processed': cleansed_data.get('total_records', 0),
        'table_name': 'inventory_shipments',
        'load_timestamp': context['execution_date'].isoformat(),
    }
    
    ti.xcom_push(key='db_load_complete', value=db_load_complete)
    return db_load_complete


def send_summary_email(**context):
    """Send summary notification after database load completes."""
    ti = context['ti']
    db_load_status = ti.xcom_pull(task_ids='load_to_db', key='db_load_complete')
    execution_date = context['execution_date']
    
    # Prepare email content
    subject = f"Supply Chain Shipment ETL Complete - {execution_date.strftime('%Y-%m-%d')}"
    
    html_content = f"""
    <h2>Supply Chain Shipment ETL Pipeline Completed</h2>
    <p><strong>Execution Date:</strong> {execution_date}</p>
    <p><strong>Status:</strong> {db_load_status.get('status', 'unknown')}</p>
    <p><strong>Records Processed:</strong> {db_load_status.get('records_processed', 0)}</p>
    <p><strong>Target Table:</strong> {db_load_status.get('table_name', 'N/A')}</p>
    <hr>
    <p>Regards,<br>Supply Chain ETL Pipeline</p>
    """
    
    # Placeholder: Configure recipient email address
    # In production, set actual recipient or use Airflow variable
    to_email = 'supply_chain_team@example.com'
    
    # Send email notification
    # Requires SMTP configuration in airflow.cfg
    try:
        send_email(
            to=to_email,
            subject=subject,
            html_content=html_content,
        )
        print(f"Summary email sent successfully to {to_email}")
    except Exception as e:
        # Fallback to logging if email fails
        print(f"Email notification logged (SMTP may not be configured): {subject}")
        print(f"Email content: {html_content}")
    
    summary_email_sent = {
        'status': 'sent',
        'recipient': to_email,
        'subject': subject,
        'sent_timestamp': execution_date.isoformat(),
    }
    
    ti.xcom_push(key='summary_email_sent', value=summary_email_sent)
    return summary_email_sent


# Define the DAG
with DAG(
    dag_id='supply_chain_shipment_etl',
    default_args=default_args,
    description='Ingest shipment extracts from three vendors, cleanse and normalize them, '
                'load into inventory database, and send summary notification',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['supply_chain', 'etl', 'staged'],
) as dag:
    
    # Task: Ingest vendor A shipment data
    ingest_vendor_a_task = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a,
    )
    
    # Task: Ingest vendor B shipment data
    ingest_vendor_b_task = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b,
    )
    
    # Task: Ingest vendor C shipment data
    ingest_vendor_c_task = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c,
    )
    
    # Task: Cleanse and normalize data
    cleanse_data_task = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data,
    )
    
    # Task: Load to inventory database
    load_to_db_task = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
    )
    
    # Task: Send summary email notification
    send_summary_email_task = PythonOperator(
        task_id='send_summary_email',
        python_callable=send_summary_email,
    )
    
    # Define task dependencies
    # Three parallel vendor ingests fan into cleanse_data,
    # then linear flow to load and notify
    [ingest_vendor_a_task, ingest_vendor_b_task, ingest_vendor_c_task] >> cleanse_data_task
    cleanse_data_task >> load_to_db_task >> send_summary_email_task