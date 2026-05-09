from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.email.operators.email import EmailOperator
from airflow.decorators import task

# Default arguments for DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# DAG definition
with DAG(
    dag_id='synthetic-generator-v2__synthetic_staged_etl_01_supply_chain_etl',
    description='Supply Chain Shipment ETL: Ingest, cleanse, and load shipment data from three vendors',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['supply_chain', 'etl', 'staged'],
    doc_md="""
    ## Supply Chain Shipment ETL
    - Purpose: Ingest shipment extracts from three vendors, cleanse and normalize them, load consolidated results into inventory database
    - Pattern: Staged ETL with parallel extract fan-in
    - Domain: Supply Chain
    """
) as dag:

    @task(task_id='ingest_vendor_a')
    def ingest_vendor_a(**context):
        """
        Ingest raw shipment data from vendor A.
        Reads CSV file and returns data as list of dictionaries.
        """
        execution_date = context['execution_date']
        file_date = execution_date.strftime('%Y%m%d')
        file_path = f'/data/shipments/vendor_a_shipments_{file_date}.csv'
        
        # In a real implementation, this would read the actual file
        # For this template, we simulate reading and returning data
        vendor_a_data = [
            {'shipment_id': f'A_{i}', 'vendor': 'A', 'sku': f'SKU_{i}', 'quantity': i} 
            for i in range(1, 101)
        ]
        return vendor_a_data

    @task(task_id='ingest_vendor_b')
    def ingest_vendor_b(**context):
        """
        Ingest raw shipment data from vendor B.
        Reads CSV file and returns data as list of dictionaries.
        """
        execution_date = context['execution_date']
        file_date = execution_date.strftime('%Y%m%d')
        file_path = f'/data/shipments/vendor_b_shipments_{file_date}.csv'
        
        vendor_b_data = [
            {'shipment_id': f'B_{i}', 'vendor': 'B', 'sku': f'SKU_{i}', 'quantity': i*2} 
            for i in range(1, 101)
        ]
        return vendor_b_data

    @task(task_id='ingest_vendor_c')
    def ingest_vendor_c(**context):
        """
        Ingest raw shipment data from vendor C.
        Reads CSV file and returns data as list of dictionaries.
        """
        execution_date = context['execution_date']
        file_date = execution_date.strftime('%Y%m%d')
        file_path = f'/data/shipments/vendor_c_shipments_{file_date}.csv'
        
        vendor_c_data = [
            {'shipment_id': f'C_{i}', 'vendor': 'C', 'sku': f'SKU_{i}', 'quantity': i*3} 
            for i in range(1, 101)
        ]
        return vendor_c_data

    @task(task_id='cleanse_data')
    def cleanse_data(vendor_a_data, vendor_b_data, vendor_c_data, **context):
        """
        Cleanse, normalize, validate, and enrich the vendor shipment data.
        - Normalizes SKU format
        - Enriches with location data (using placeholder enrichment source)
        - Validates required fields
        - Combines all vendor data
        """
        # Combine all vendor data
        all_data = vendor_a_data + vendor_b_data + vendor_c_data
        
        # Normalize SKUs (convert to uppercase, remove whitespace)
        for record in all_data:
            if 'sku' in record:
                record['sku'] = str(record['sku']).strip().upper()
        
        # Enrich with location data (placeholder - would integrate with location service)
        # In production, this would call an external location enrichment service
        for record in all_data:
            record['location_enriched'] = True
            record['warehouse_code'] = f'WH_{record["vendor"]}'
        
        # Validate required fields
        cleansed_data = []
        for record in all_data:
            if all(key in record and record[key] is not None for key in ['shipment_id', 'vendor', 'sku', 'quantity']):
                cleansed_data.append(record)
        
        return cleansed_data

    @task(task_id='load_to_db')
    def load_to_db(cleansed_shipment_data, **context):
        """
        Load the processed shipment data into the inventory database.
        Uses PostgreSQL connection configured in Airflow.
        """
        # Database connection ID should be configured in Airflow connections
        # Default connection ID for inventory database
        conn_id = 'inventory_db'
        
        # Table name - should be configurable via Airflow Variable or connection
        table_name = 'inventory_shipments'  # Placeholder - should be parameterized
        
        hook = PostgresHook(postgres_conn_id=conn_id)
        
        # Insert data - in production would use batch insert with proper error handling
        # For this template, we simulate the load operation
        if cleansed_shipment_data:
            # In real implementation:
            # hook.insert_rows(table=table_name, rows=cleansed_shipment_data)
            pass
        
        return {'rows_loaded': len(cleansed_shipment_data), 'table': table_name}

    @task(task_id='send_summary_email')
    def send_summary_email(db_load_complete, **context):
        """
        Send a summary notification after the database load completes.
        Uses Airflow's email configuration.
        """
        execution_date = context['execution_date']
        ds = execution_date.strftime('%Y-%m-%d')
        
        # Email configuration - should be parameterized
        # In production, recipient list would come from Airflow Variable or configuration
        to_email = ['data-team@company.com']  # Placeholder recipient
        
        subject = f'Supply Chain ETL Summary - {ds}'
        
        html_content = f"""
        <h3>Supply Chain Shipment ETL Completion Report</h3>
        <p><strong>Execution Date:</strong> {ds}</p>
        <p><strong>Status:</strong> SUCCESS</p>
        <p><strong>Database Load:</strong> Completed</p>
        <p><strong>Rows Loaded:</strong> {db_load_complete.get('rows_loaded', 'N/A')}</p>
        <p><strong>Target Table:</strong> {db_load_complete.get('table', 'N/A')}</p>
        <hr>
        <p><em>This is an automated message from the Supply Chain ETL pipeline.</em></p>
        """
        
        # In production, would use EmailOperator directly or send via SMTP
        # For this task function, we simulate sending
        return {'email_sent': True, 'recipients': to_email}

    # Define task dependencies
    ingest_vendor_a_task = ingest_vendor_a()
    ingest_vendor_b_task = ingest_vendor_b()
    ingest_vendor_c_task = ingest_vendor_c()
    
    cleanse_data_task = cleanse_data(
        vendor_a_data=ingest_vendor_a_task,
        vendor_b_data=ingest_vendor_b_task,
        vendor_c_data=ingest_vendor_c_task
    )
    
    load_to_db_task = load_to_db(cleansed_shipment_data=cleanse_data_task)
    
    send_summary_email_task = send_summary_email(db_load_complete=load_to_db_task)

    # Explicit dependencies (parallel ingest -> cleanse -> load -> notify)
    [ingest_vendor_a_task, ingest_vendor_b_task, ingest_vendor_c_task] >> cleanse_data_task
    cleanse_data_task >> load_to_db_task
    load_to_db_task >> send_summary_email_task