import datetime
import logging
from typing import Any, Dict

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
}

def ingest_vendor_a(**context) -> Dict[str, Any]:
    """
    Ingest raw shipment data from vendor A.
    Input: vendor_a_shipments_20240115.csv
    Output: vendor_a_data
    """
    # In a real implementation, this would read the CSV file
    # For demonstration, we simulate data ingestion
    logging.info("Ingesting vendor A shipment data")
    vendor_a_data = {
        'vendor': 'A',
        'records': 100,
        'data': [{'shipment_id': f'A_{i}', 'sku': f'SKU_A_{i}'} for i in range(10)]
    }
    return vendor_a_data

def ingest_vendor_b(**context) -> Dict[str, Any]:
    """
    Ingest raw shipment data from vendor B.
    Input: vendor_b_shipments_20240115.csv
    Output: vendor_b_data
    """
    logging.info("Ingesting vendor B shipment data")
    vendor_b_data = {
        'vendor': 'B',
        'records': 150,
        'data': [{'shipment_id': f'B_{i}', 'sku': f'SKU_B_{i}'} for i in range(15)]
    }
    return vendor_b_data

def ingest_vendor_c(**context) -> Dict[str, Any]:
    """
    Ingest raw shipment data from vendor C.
    Input: vendor_c_shipments_20240115.csv
    Output: vendor_c_data
    """
    logging.info("Ingesting vendor C shipment data")
    vendor_c_data = {
        'vendor': 'C',
        'records': 200,
        'data': [{'shipment_id': f'C_{i}', 'sku': f'SKU_C_{i}'} for i in range(20)]
    }
    return vendor_c_data

def cleanse_data(**context) -> Dict[str, Any]:
    """
    Cleanse, normalize, validate, and enrich the vendor shipment data.
    Inputs: vendor_a_data, vendor_b_data, vendor_c_data
    Output: cleansed_shipment_data
    """
    ti = context['ti']
    
    # Pull data from upstream tasks
    vendor_a_data = ti.xcom_pull(task_ids='ingest_vendor_a')
    vendor_b_data = ti.xcom_pull(task_ids='ingest_vendor_b')
    vendor_c_data = ti.xcom_pull(task_ids='ingest_vendor_c')
    
    logging.info(f"Cleansing data from vendors: A({vendor_a_data['records']}), "
                 f"B({vendor_b_data['records']}), C({vendor_c_data['records']})")
    
    # Combine and cleanse data
    all_data = []
    all_data.extend(vendor_a_data['data'])
    all_data.extend(vendor_b_data['data'])
    all_data.extend(vendor_c_data['data'])
    
    # Apply normalization and enrichment
    cleansed_data = []
    for record in all_data:
        # Normalize SKU format
        normalized_record = record.copy()
        normalized_record['sku'] = normalized_record['sku'].upper()
        
        # Enrich with location data (simulated)
        normalized_record['location'] = 'WAREHOUSE_MAIN'
        normalized_record['processed_at'] = datetime.datetime.now().isoformat()
        
        cleansed_data.append(normalized_record)
    
    cleansed_shipment_data = {
        'total_records': len(cleansed_data),
        'data': cleansed_data,
        'cleansed_at': datetime.datetime.now().isoformat()
    }
    
    logging.info(f"Cleansed {len(cleansed_data)} total records")
    return cleansed_shipment_data

def load_to_db(**context) -> Dict[str, Any]:
    """
    Load the processed shipment data into the inventory database.
    Input: cleansed_shipment_data
    Output: db_load_complete
    """
    ti = context['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_data')
    
    logging.info(f"Loading {cleansed_data['total_records']} records to database")
    
    # In a real implementation, this would insert data into PostgreSQL
    # For demonstration, we simulate database load
    db_load_complete = {
        'status': 'success',
        'records_loaded': cleansed_data['total_records'],
        'loaded_at': datetime.datetime.now().isoformat(),
        'table': 'shipment_inventory'  # Assumed table name
    }
    
    return db_load_complete

with DAG(
    dag_id='supply_chain_shipment_etl',
    default_args=default_args,
    description='Supply Chain Shipment ETL Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['supply_chain', 'etl', 'shipment'],
) as dag:
    
    # Extract Stage - Parallel vendor ingests
    with TaskGroup('extract_stage', tooltip='Extract vendor shipment data') as extract_stage:
        ingest_vendor_a_task = PythonOperator(
            task_id='ingest_vendor_a',
            python_callable=ingest_vendor_a,
            retries=2,
            retry_delay=datetime.timedelta(minutes=5),
        )
        
        ingest_vendor_b_task = PythonOperator(
            task_id='ingest_vendor_b',
            python_callable=ingest_vendor_b,
            retries=2,
            retry_delay=datetime.timedelta(minutes=5),
        )
        
        ingest_vendor_c_task = PythonOperator(
            task_id='ingest_vendor_c',
            python_callable=ingest_vendor_c,
            retries=2,
            retry_delay=datetime.timedelta(minutes=5),
        )
    
    # Transform Stage
    cleanse_data_task = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Load Stage
    load_to_db_task = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Notification Stage
    send_summary_email_task = EmailOperator(
        task_id='send_summary_email',
        to='operations@example.com',  # Default recipient
        subject='Supply Chain Shipment ETL Completed',
        html_content="""
        <h3>Supply Chain Shipment ETL Summary</h3>
        <p>The daily shipment ETL pipeline has completed successfully.</p>
        <p>Database load status: {{ ti.xcom_pull(task_ids='load_to_db')['status'] }}</p>
        <p>Records processed: {{ ti.xcom_pull(task_ids='load_to_db')['records_loaded'] }}</p>
        <p>Completed at: {{ ti.xcom_pull(task_ids='load_to_db')['loaded_at'] }}</p>
        """,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Define dependencies
    extract_stage >> cleanse_data_task >> load_to_db_task >> send_summary_email_task