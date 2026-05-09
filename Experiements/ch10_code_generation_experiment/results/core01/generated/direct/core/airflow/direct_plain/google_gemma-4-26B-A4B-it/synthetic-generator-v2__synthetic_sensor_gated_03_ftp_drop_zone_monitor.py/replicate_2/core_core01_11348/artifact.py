from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.base import PokeReturnValue
from airflow.providers.ftp.sensors.ftp import FTPFileSensor
from airflow.providers.ftp.operators.ftp import FTPOperator
import logging

# Default arguments based on pipeline description
default_args = {
    'owner': 'inventory_team',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def download_vendor_file_logic(**kwargs):
    """
    Simulates downloading the file from FTP to the local filesystem.
    In a real scenario, this would use an FTPHook to transfer the file.
    """
    remote_path = 'vendor_inventory.csv'
    local_path = '/tmp/vendor_inventory.csv'
    logging.info(f"Downloading {remote_path} from FTP to {local_path}")
    # Logic to perform actual FTP download would go here
    return local_path

def cleanse_vendor_data_logic(**kwargs):
    """
    Simulates cleansing the vendor data (removing nulls, standardizing).
    """
    input_path = '/tmp/vendor_inventory.csv'
    logging.info(f"Cleansing data from {input_path}")
    # Logic to read CSV, cleanse, and save would go here
    cleansed_data_signal = "cleansed_vendor_data_ready"
    return cleansed_data_signal

def merge_with_internal_inventory_logic(**kwargs):
    """
    Simulates merging cleansed data with the internal database.
    """
    logging.info("Merging cleansed vendor data with internal inventory table.")
    # Logic to perform SQL MERGE or UPSERT would go here
    logging.info("Successfully updated internal inventory table.")
    return "updated_internal_inventory"

with DAG(
    dag_id='ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for a vendor inventory file on FTP, download it, cleanse it, and merge it.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['inventory', 'ftp', 'sensor_gated'],
) as dag:

    # 1. wait_for_ftp_file
    # Mechanism: wait_poll (using FTPFileSensor)
    wait_for_ftp_file = FTPFileSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',  # Assumes an FTP connection is defined in Airflow
        path='vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
    )

    # 2. download_vendor_file
    # Mechanism: python_callable (simulating the transfer)
    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_logic,
    )

    # 3. cleanse_vendor_data
    # Mechanism: python_callable
    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_logic,
    )

    # 4. merge_with_internal_inventory
    # Mechanism: python_callable (simulating SQL merge)
    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_logic,
    )

    # Explicit Dependencies
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory