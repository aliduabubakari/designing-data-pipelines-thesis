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
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def download_vendor_file_func(**kwargs):
    """
    Simulates downloading the file from FTP to the local filesystem.
    In a real scenario, this would use an FTPHook to transfer the file.
    """
    remote_file = 'vendor_inventory.csv'
    local_path = '/tmp/vendor_inventory.csv'
    logging.info(f"Downloading {remote_file} to {local_path}")
    # Mocking file creation for execution purposes
    with open(local_path, 'w') as f:
        f.write("id,item,quantity,price\n1,widget,10,5.0\n2,gadget,5,20.0")
    return local_path

def cleanse_vendor_data_func(**kwargs):
    """
    Cleans null values and standardizes the vendor inventory data.
    """
    input_path = '/tmp/vendor_inventory.csv'
    output_path = '/tmp/cleansed_vendor_data.csv'
    logging.info(f"Cleansing data from {input_path}")
    
    # Mocking cleansing logic
    with open(input_path, 'r') as f_in, open(output_path, 'w') as f_out:
        header = f_in.readline()
        f_out.write(header)
        for line in f_in:
            # Simple mock: strip whitespace and ensure no empty lines
            clean_line = line.strip()
            if clean_line:
                f_out.write(clean_line + '\n')
    
    logging.info(f"Data cleansed and saved to {output_path}")
    return output_path

def merge_with_internal_inventory_func(**kwargs):
    """
    Merges the cleansed vendor inventory data with the internal inventory table.
    """
    cleansed_data_path = '/tmp/cleansed_vendor_data.csv'
    logging.info(f"Merging {cleansed_data_path} with internal inventory database")
    # In a real scenario, this would use a PostgresHook or similar to perform an UPSERT
    logging.info("Merge complete. Table 'updated_internal_inventory' updated.")

with DAG(
    dag_id='ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for a vendor inventory file on FTP, download it, cleanse it, and merge it.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['inventory', 'vendor'],
) as dag:

    # 1. wait_for_ftp_file
    # Using FTPFileSensor to monitor the FTP server
    wait_for_ftp_file = FTPFileSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',  # Assumes an FTP connection is defined in Airflow
        filename='vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
        mode='poke'
    )

    # 2. download_vendor_file
    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_func,
    )

    # 3. cleanse_vendor_data
    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_func,
    )

    # 4. merge_with_internal_inventory
    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_func,
    )

    # Define Dependencies
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory