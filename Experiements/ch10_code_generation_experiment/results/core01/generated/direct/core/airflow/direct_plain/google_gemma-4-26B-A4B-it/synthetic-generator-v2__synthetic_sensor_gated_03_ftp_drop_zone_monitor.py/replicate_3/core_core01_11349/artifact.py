from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.base import PokeReturnValue
from airflow.providers.ftp.sensors.ftp import FTPFileSensor
from airflow.providers.ftp.operators.ftp import FTPOperator
import pandas as pd
import os

# Default arguments based on pipeline description
default_args = {
    'owner': 'inventory_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def download_vendor_file_callable(**kwargs):
    """
    Simulates downloading the file from FTP to the local filesystem.
    In a real scenario, this would use an FTPHook to transfer the file.
    """
    remote_path = 'vendor_inventory.csv'
    local_path = '/tmp/vendor_inventory.csv'
    
    # Mocking the download process for execution purposes
    # In production, use: FTPHook(ftp_conn_id='ftp_default').get_conn().retrievebinary(...)
    print(f"Downloading {remote_path} to {local_path}")
    
    # Create a dummy file for demonstration if it doesn't exist
    df = pd.DataFrame({'item_id': [1, 2, 3], 'qty': [10, None, 15], 'vendor': ['A', 'B', 'A']})
    df.to_csv(local_path, index=False)
    return local_path

def cleanse_vendor_data_callable(**kwargs):
    """
    Cleans null values and standardizes the vendor inventory data.
    """
    input_path = '/tmp/vendor_inventory.csv'
    output_path = '/tmp/cleansed_vendor_data.csv'
    
    print(f"Cleansing data from {input_path}")
    df = pd.read_csv(input_path)
    
    # Clean null values (as per objective)
    df = df.fillna({'qty': 0})
    df['vendor'] = df['vendor'].str.upper()
    
    df.to_csv(output_path, index=False)
    return output_path

def merge_with_internal_inventory_callable(**kwargs):
    """
    Merges the cleansed vendor inventory data with the internal inventory table.
    """
    cleansed_data_path = '/tmp/cleansed_vendor_data.csv'
    print(f"Merging {cleansed_data_path} with internal inventory database")
    
    # In a real scenario, this would involve a SQL connection (e.g., PostgresHook)
    # and a merge/upsert SQL command.
    df_cleansed = pd.read_csv(cleansed_data_path)
    
    # Mocking the merge logic
    print("Successfully updated internal inventory table.")
    return "updated_internal_inventory"

with DAG(
    dag_id='ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for a vendor inventory file on FTP, download it, cleanse it, and merge it.',
    schedule_interval='@daily',
    catchup=False,
    tags=['inventory', 'sensor_gated'],
) as dag:

    # 1. wait_for_ftp_file
    # Mechanism: wait_poll (using FTPFileSensor)
    wait_for_ftp_file = FTPFileSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',
        path='vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
    )

    # 2. download_vendor_file
    # Mechanism: python_callable (simulating FTP transfer)
    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_callable,
    )

    # 3. cleanse_vendor_data
    # Mechanism: python_callable
    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_callable,
    )

    # 4. merge_with_internal_inventory
    # Mechanism: python_callable (simulating SQL merge)
    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_callable,
    )

    # Explicit Dependencies
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory