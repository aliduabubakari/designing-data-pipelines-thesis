from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import csv
import os

# Default arguments for DAG
default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
with DAG(
    'supply_chain_shipment_etl',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['supply_chain', 'etl', 'staged_etl'],
) as dag:

    def ingest_vendor_a(**context):
        """Ingest raw shipment data from vendor A."""
        execution_date = context['ds']
        date_str = execution_date.replace('-', '')
        filename = f'vendor_a_shipments_{date_str}.csv'
        filepath = f'/data/incoming/{filename}'
        
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"Vendor A file not found: {filepath}")
        
        data = []
        with open(filepath, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                data.append(row)
        
        return data

    def ingest_vendor_b(**context):
        """Ingest raw shipment data from vendor B."""
        execution_date = context['ds']
        date_str = execution_date.replace('-', '')
        filename = f'vendor_b_shipments_{date_str}.csv'
        filepath = f'/data/incoming/{filename}'
        
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"Vendor B file not found: {filepath}")
        
        data = []
        with open(filepath, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                data.append(row)
        
        return data

    def ingest_vendor_c(**context):
        """Ingest raw shipment data from vendor C."""
        execution_date = context['ds']
        date_str = execution_date.replace('-', '')
        filename = f'vendor_c_shipments_{date_str}.csv'
        filepath = f'/data/incoming/{filename}'
        
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"Vendor C file not found: {filepath}")
        
        data = []
        with open(filepath, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                data.append(row)
        
        return data

    def cleanse_data(**context):
        """Cleanse, normalize, validate, and enrich vendor shipment data."""
        ti = context['ti']
        vendor_a_data = ti.xcom_pull(task_ids='ingest_vendor_a')
        vendor_b_data = ti.xcom_pull(task_ids='ingest_vendor_b')
        vendor_c_data = ti.xcom_pull(task_ids='ingest_vendor_c')
        
        cleansed = []
        
        # Normalize vendor A data (assumed schema: shipment_id, sku, qty, from, to)
        for row in vendor_a_data:
            cleansed.append({
                'shipment_id': row.get('shipment_id'),
                'sku': row.get('sku', '').upper().strip(),
                'quantity': row.get('qty'),
                'origin': row.get('from', '').strip(),
                'destination': row.get('to', '').strip(),
                'vendor': 'A'
            })
        
        # Normalize vendor B data (assumed schema: id, product, amount, source, target)
        for row in vendor_b_data:
            cleansed.append({
                'shipment_id': row.get('id'),
                'sku': row.get('product', '').upper().strip(),
                'quantity': row.get('amount'),
                'origin': row.get('source', '').strip(),
                'destination': row.get('target', '').strip(),
                'vendor': 'B'
            })
        
        # Normalize vendor C data (assumed schema: shipment_id, item, count, origin, dest)
        for row in vendor_c_data:
            cleansed.append({
                'shipment_id': row.get('shipment_id'),
                'sku': row.get('item', '').upper().strip(),
                'quantity': row.get('count'),
                'origin': row.get('origin', '').strip(),
                'destination': row.get('dest', '').strip(),
                'vendor': 'C'
            })
        
        # Basic validation: filter out records with missing critical fields
        validated = []
        for record in cleansed:
            if all(record.get(field) for field in ['shipment_id', 'sku', 'quantity', 'origin', 'destination']):
                validated.append(record)
        
        return validated

    def load_to_db(**context):
        """Load processed shipment data into inventory database."""
        ti = context['ti']
        cleansed_data = ti.xcom_pull(task_ids='cleanse_data')
        
        if not cleansed_data:
            raise ValueError("No cleansed data available to load")
        
        # Get PostgreSQL hook
        hook = PostgresHook(postgres_conn_id='inventory_db')
        conn = hook.get_conn()
        cursor = conn.cursor()
        
        # Create table if not exists (minimal safe implementation)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS shipments (
                shipment_id VARCHAR(255) PRIMARY KEY,
                sku VARCHAR(255) NOT NULL,
                quantity INTEGER NOT NULL,
                origin VARCHAR(255) NOT NULL,
                destination VARCHAR(255) NOT NULL,
                vendor VARCHAR(10) NOT NULL,
                load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Insert data with UPSERT logic
        for record in cleansed_data:
            cursor.execute("""
                INSERT INTO shipments 
                (shipment_id, sku, quantity, origin, destination, vendor)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (shipment_id) 
                DO UPDATE SET
                    sku = EXCLUDED.sku,
                    quantity = EXCLUDED.quantity,
                    origin = EXCLUDED.origin,
                    destination = EXCLUDED.destination,
                    vendor = EXCLUDED.vendor,
                    load_timestamp = CURRENT_TIMESTAMP
            """, (
                record['shipment_id'],
                record['sku'],
                record['quantity'],
                record['origin'],
                record['destination'],
                record['vendor']
            ))
        
        conn.commit()
        cursor.close()
        conn.close()
        
        return True

    # Define tasks
    ingest_vendor_a_task = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a,
        provide_context=True,
    )

    ingest_vendor_b_task = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b,
        provide_context=True,
    )

    ingest_vendor_c_task = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c,
        provide_context=True,
    )

    cleanse_data_task = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data,
        provide_context=True,
    )

    load_to_db_task = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
        provide_context=True,
    )

    send_summary_email_task = EmailOperator(
        task_id='send_summary_email',
        to='supply_chain_team@example.com',
        subject='Supply Chain Shipment ETL - Daily Summary',
        html_content="""
        <h3>Supply Chain Shipment ETL Complete</h3>
        <p>The daily shipment data processing has completed successfully.</p>
        <p>Timestamp: {{ ts }}</p>
        <p>All vendor data has been ingested, cleansed, and loaded to the inventory database.</p>
        """,
    )

    # Set dependencies
    [ingest_vendor_a_task, ingest_vendor_b_task, ingest_vendor_c_task] >> cleanse_data_task
    cleanse_data_task >> load_to_db_task >> send_summary_email_task