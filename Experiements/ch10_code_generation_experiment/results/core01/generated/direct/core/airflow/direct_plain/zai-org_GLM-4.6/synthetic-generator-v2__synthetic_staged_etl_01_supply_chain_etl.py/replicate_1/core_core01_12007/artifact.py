from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.smtp.operators.smtp import SmtpOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_staged_etl_01_supply_chain_etl',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['supply_chain', 'etl', 'batch'],
    description='Ingest shipment extracts from three vendors, cleanse and normalize them, load the consolidated results into an inventory database, and send a summary notification.',
) as dag:
    
    def ingest_vendor_a_callable(**context):
        """Ingest raw shipment data from vendor A."""
        execution_date = context['ds']
        filename = f'vendor_a_shipments_{execution_date.replace("-", "")}.csv'
        print(f"Ingesting vendor A data from {filename}")
        # Simulate data ingestion
        return {"vendor": "A", "records": 1000, "file": filename}
    
    def ingest_vendor_b_callable(**context):
        """Ingest raw shipment data from vendor B."""
        execution_date = context['ds']
        filename = f'vendor_b_shipments_{execution_date.replace("-", "")}.csv'
        print(f"Ingesting vendor B data from {filename}")
        # Simulate data ingestion
        return {"vendor": "B", "records": 800, "file": filename}
    
    def ingest_vendor_c_callable(**context):
        """Ingest raw shipment data from vendor C."""
        execution_date = context['ds']
        filename = f'vendor_c_shipments_{execution_date.replace("-", "")}.csv'
        print(f"Ingesting vendor C data from {filename}")
        # Simulate data ingestion
        return {"vendor": "C", "records": 1200, "file": filename}
    
    def cleanse_data_callable(**context):
        """Cleanse, normalize, validate, and enrich the vendor shipment data."""
        ti = context['ti']
        vendor_a_data = ti.xcom_pull(task_ids='ingest_vendor_a')
        vendor_b_data = ti.xcom_pull(task_ids='ingest_vendor_b')
        vendor_c_data = ti.xcom_pull(task_ids='ingest_vendor_c')
        
        print(f"Cleansing data from vendors A, B, and C")
        print(f"Vendor A: {vendor_a_data}")
        print(f"Vendor B: {vendor_b_data}")
        print(f"Vendor C: {vendor_c_data}")
        
        # Simulate data cleansing and normalization
        total_records = sum([
            vendor_a_data.get('records', 0),
            vendor_b_data.get('records', 0),
            vendor_c_data.get('records', 0)
        ])
        
        # Simulate SKU normalization and location enrichment
        cleansed_data = {
            "total_records": total_records,
            "normalized_skus": total_records * 0.95,  # 95% successfully normalized
            "enriched_locations": total_records * 0.88,  # 88% successfully enriched
            "validation_errors": total_records * 0.02,  # 2% validation errors
        }
        
        print(f"Cleansed data summary: {cleansed_data}")
        return cleansed_data
    
    def load_to_db_callable(**context):
        """Load the processed shipment data into the inventory database."""
        ti = context['ti']
        cleansed_data = ti.xcom_pull(task_ids='cleanse_data')
        
        print(f"Loading {cleansed_data['total_records']} records to inventory database")
        print(f"Normalized SKUs: {cleansed_data['normalized_skus']}")
        print(f"Enriched locations: {cleansed_data['enriched_locations']}")
        
        # Simulate database load
        load_status = {
            "loaded_records": cleansed_data['total_records'],
            "load_timestamp": datetime.now().isoformat(),
            "table": "inventory.shipments",
            "status": "success"
        }
        
        print(f"Database load complete: {load_status}")
        return load_status
    
    # Define tasks
    ingest_vendor_a = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a_callable,
    )
    
    ingest_vendor_b = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b_callable,
    )
    
    ingest_vendor_c = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c_callable,
    )
    
    cleanse_data = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data_callable,
    )
    
    load_to_db = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db_callable,
    )
    
    send_summary_email = SmtpOperator(
        task_id='send_summary_email',
        smtp_conn_id='smtp_default',
        to='supply-chain-team@example.com',
        subject='Supply Chain Shipment ETL Summary - {{ ds }}',
        html_content="""
        <h2>Supply Chain Shipment ETL Summary</h2>
        <p>Date: {{ ds }}</p>
        <p>ETL Run: {{ run_id }}</p>
        <p>Status: Completed Successfully</p>
        <br>
        <p>Shipment data has been processed and loaded to the inventory database.</p>
        """,
    )
    
    # Define dependencies
    [ingest_vendor_a, ingest_vendor_b, ingest_vendor_c] >> cleanse_data
    cleanse_data >> load_to_db
    load_to_db >> send_summary_email