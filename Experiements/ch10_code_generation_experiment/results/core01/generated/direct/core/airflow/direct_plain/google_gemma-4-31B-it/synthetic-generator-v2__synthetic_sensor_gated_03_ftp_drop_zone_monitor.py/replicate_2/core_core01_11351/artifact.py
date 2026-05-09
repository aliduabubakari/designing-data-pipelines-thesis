from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.ftp_sensor import FTPSensor
from airflow.providers.ftp.hooks.ftp import FTPHook

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def download_vendor_file_callable():
    """
    Downloads the vendor inventory file from FTP to local filesystem.
    """
    ftp_conn_id = 'ftp_default'
    remote_path = 'vendor_inventory.csv'
    local_path = '/tmp/vendor_inventory.csv'
    
    logging.info(f"Downloading {remote_path} from FTP to {local_path}")
    ftp_hook = FTPHook(ftp_conn_id=ftp_conn_id)
    ftp_hook.retrieve_file(remote_path, local_path)
    return local_path

def cleanse_vendor_data_callable():
    """
    Cleans null values and standardizes the vendor inventory data.
    """
    input_path = '/tmp/vendor_inventory.csv'
    output_path = '/tmp/cleansed_vendor_data.csv'
    
    logging.info(f"Cleansing data from {input_path}")
    # Mock implementation of data cleansing
    with open(input_path, 'r') as f_in, open(output_path, 'w') as f_out:
        for line in f_in:
            # Simple logic to remove empty lines or null-like strings
            if line.strip() and 'NULL' not in line:
                f_out.write(line)
    
    return output_path

def merge_with_internal_inventory_callable():
    """
    Merges the cleansed vendor inventory data with the internal inventory table.
    """
    cleansed_data_path = '/tmp/cleansed_vendor_data.csv'
    db_conn_id = 'database_default'
    
    logging.info(f"Merging {cleansed_data_path} into internal inventory table")
    # In a real scenario, this would use a PostgresHook or MySqlHook to perform an UPSERT
    # For this implementation, we simulate the database interaction
    logging.info("Executing SQL: MERGE INTO internal_inventory USING cleansed_vendor_data ...")
    logging.info("Successfully updated internal_inventory table.")
    return "updated_internal_inventory"

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor',
    name='ftp_vendor_inventory_processor',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['inventory', 'sensor_gated'],
) as dag:

    # 1. Wait for FTP file (wait_poll mechanism)
    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',
        path='vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # 2. Download vendor file (python_callable mechanism)
    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_callable,
    )

    # 3. Cleanse vendor data (python_callable mechanism)
    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_callable,
    )

    # 4. Merge with internal inventory (python_callable/sql_query mechanism)
    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_callable,
    )

    # Define dependencies
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory