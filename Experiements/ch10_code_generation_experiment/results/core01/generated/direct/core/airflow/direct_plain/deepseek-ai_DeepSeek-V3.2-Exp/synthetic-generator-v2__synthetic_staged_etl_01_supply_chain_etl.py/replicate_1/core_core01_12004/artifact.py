import datetime
import logging
from typing import Dict, Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='supply_chain_shipment_etl',
    default_args=default_args,
    description='Supply Chain Shipment ETL Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['supply_chain', 'etl'],
) as dag:

    # Task 1: Ingest Vendor A data
    def ingest_vendor_a(**kwargs):
        """
        Ingest raw shipment data from vendor A.
        """
        # In a real implementation, this would read the CSV file
        # For demonstration, we'll simulate ingestion
        logging.info("Ingesting vendor A data from vendor_a_shipments_20240115.csv")
        vendor_a_data = {"vendor": "A", "data": "processed_vendor_a_data"}
        kwargs['ti'].xcom_push(key='vendor_a_data', value=vendor_a_data)
        return vendor_a_data

    task_ingest_vendor_a = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Task 2: Ingest Vendor B data
    def ingest_vendor_b(**kwargs):
        """
        Ingest raw shipment data from vendor B.
        """
        logging.info("Ingesting vendor B data from vendor_b_shipments_20240115.csv")
        vendor_b_data = {"vendor": "B", "data": "processed_vendor_b_data"}
        kwargs['ti'].xcom_push(key='vendor_b_data', value=vendor_b_data)
        return vendor_b_data

    task_ingest_vendor_b = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Task 3: Ingest Vendor C data
    def ingest_vendor_c(**kwargs):
        """
        Ingest raw shipment data from vendor C.
        """
        logging.info("Ingesting vendor C data from vendor_c_shipments_20240115.csv")
        vendor_c_data = {"vendor": "C", "data": "processed_vendor_c_data"}
        kwargs['ti'].xcom_push(key='vendor_c_data', value=vendor_c_data)
        return vendor_c_data

    task_ingest_vendor_c = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Task 4: Cleanse and normalize data
    def cleanse_data(**kwargs):
        """
        Cleanse, normalize, validate, and enrich the vendor shipment data.
        """
        ti = kwargs['ti']
        
        # Pull data from all three vendors
        vendor_a_data = ti.xcom_pull(task_ids='ingest_vendor_a', key='vendor_a_data')
        vendor_b_data = ti.xcom_pull(task_ids='ingest_vendor_b', key='vendor_b_data')
        vendor_c_data = ti.xcom_pull(task_ids='ingest_vendor_c', key='vendor_c_data')
        
        logging.info(f"Cleansing data from vendors: {vendor_a_data['vendor']}, "
                    f"{vendor_b_data['vendor']}, {vendor_c_data['vendor']}")
        
        # Simulate data cleansing, normalization, and enrichment
        cleansed_data = {
            "source": "all_vendors",
            "data": "cleansed_and_normalized_shipment_data",
            "sku_normalized": True,
            "location_enriched": True,
            "timestamp": datetime.datetime.now().isoformat()
        }
        
        ti.xcom_push(key='cleansed_shipment_data', value=cleansed_data)
        return cleansed_data

    task_cleanse_data = PythonOperator(
        task_id='cleanse_data',
        python_callable=cleanse_data,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Task 5: Load data to PostgreSQL database
    def load_to_db(**kwargs):
        """
        Load the processed shipment data into the inventory database.
        """
        ti = kwargs['ti']
        cleansed_data = ti.xcom_pull(task_ids='cleanse_data', key='cleansed_shipment_data')
        
        logging.info(f"Loading cleansed data to PostgreSQL inventory database")
        logging.info(f"Data to load: {cleansed_data}")
        
        # In a real implementation, this would insert data into PostgreSQL
        # For demonstration, we'll simulate the database load
        db_load_status = {
            "status": "success",
            "rows_loaded": 1000,  # Example count
            "timestamp": datetime.datetime.now().isoformat()
        }
        
        ti.xcom_push(key='db_load_complete', value=db_load_status)
        return db_load_status

    task_load_to_db = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Task 6: Send summary email notification
    task_send_summary_email = EmailOperator(
        task_id='send_summary_email',
        to='recipient@example.com',  # Should be configured via Airflow variables/connections
        subject='Supply Chain Shipment ETL Completed Successfully',
        html_content="""
        <h3>Supply Chain Shipment ETL Summary</h3>
        <p>The daily supply chain shipment ETL pipeline has completed successfully.</p>
        <p><strong>Execution Time:</strong> {{ execution_date }}</p>
        <p><strong>Status:</strong> All tasks completed successfully</p>
        <p><strong>Pipeline:</strong> supply_chain_shipment_etl</p>
        <p>Data from all three vendors has been ingested, cleansed, normalized, and loaded to the inventory database.</p>
        """,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    # Set up task dependencies
    # Parallel vendor ingest tasks
    [task_ingest_vendor_a, task_ingest_vendor_b, task_ingest_vendor_c] >> task_cleanse_data
    
    # Sequential flow after cleansing
    task_cleanse_data >> task_load_to_db >> task_send_summary_email