from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.email import send_email

# Default arguments for the DAG
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
with DAG(
    dag_id='supply_chain_shipment_etl',
    default_args=default_args,
    description='Ingest shipment extracts from three vendors, cleanse and normalize them, load into inventory DB, and notify.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['supply_chain', 'staged_etl'],
) as dag:

    def ingest_vendor_a(**context):
        # Simulate ingestion of vendor A data from file
        # In real use, this would read vendor_a_shipments_{{ ds_nodash }}.csv
        file_path = f"vendor_a_shipments_{context['ds_nodash']}.csv"
        # Placeholder logic: assume file exists and data is loaded into XCom or temp storage
        # For demo, just return a mock structure
        return {"vendor": "A", "records": 100}

    def ingest_vendor_b(**context):
        file_path = f"vendor_b_shipments_{context['ds_nodash']}.csv"
        return {"vendor": "B", "records": 120}

    def ingest_vendor_c(**context):
        file_path = f"vendor_c_shipments_{context['ds_nodash']}.csv"
        return {"vendor": "C", "records": 95}

    def cleanse_data(**context):
        # Pull data from upstream tasks
        vendor_a = context['ti'].xcom_pull(task_ids='ingest_vendor_a')
        vendor_b = context['ti'].xcom_pull(task_ids='ingest_vendor_b')
        vendor_c = context['ti'].xcom_pull(task_ids='ingest_vendor_c')

        # Simulate cleansing, normalization, enrichment
        total_records = vendor_a['records'] + vendor_b['records'] + vendor_c['records']
        cleansed_data = {
            "total_shipments": total_records,
            "normalized_skus": total_records,  # simplified
            "enriched_locations": total_records,
        }
        return cleansed_data

    def load_to_db(**context):
        cleansed_data = context['ti'].xcom_pull(task_ids='cleansed_data')
        # Use PostgresHook to connect to inventory DB
        pg_hook = PostgresHook(postgres_conn_id='inventory_db')
        # In real use, this would insert data into a table
        # For demo, just log or simulate
        rows = cleansed_data['total_shipments']
        # Example: pg_hook.run("INSERT INTO shipments ...")
        return {"rows_loaded": rows, "status": "success"}

    def send_summary_email(**context):
        load_result = context['ti'].xcom_pull(task_ids='load_to_db')
        subject = "Supply Chain Shipment ETL Completed"
        html_content = f"""
        <p>The daily shipment ETL has completed successfully.</p>
        <p>Total rows loaded: {load_result['rows_loaded']}</p>
        <p>Status: {load_result['status']}</p>
        """
        # Send email using Airflow's built-in email utility
        send_email(
            to=['data-team@example.com'],  # assumed recipient
            subject=subject,
            html_content=html_content
        )

    # Define tasks
    ingest_a = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a,
    )

    ingest_b = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b,
    )

    ingest_c = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c,
    )

    cleanse = PythonOperator(
        task_id='cleansed_data',
        python_callable=cleans_data,
    )

    load = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
    )

    notify = PythonOperator(
        task_id='send_summary_email',
        python_callable=send_summary_email,
    )

    # Set dependencies
    [ingest_a, ingest_b, ingest_c] >> cleanse >> load >> notify