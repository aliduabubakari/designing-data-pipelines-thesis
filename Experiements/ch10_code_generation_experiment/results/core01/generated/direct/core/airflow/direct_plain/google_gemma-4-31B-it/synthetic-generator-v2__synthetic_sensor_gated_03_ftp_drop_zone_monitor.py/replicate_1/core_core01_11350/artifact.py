import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.operators.python import PythonOperator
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

# Constants
FTP_CONN_ID = 'ftp_default'
DB_CONN_ID = 'inventory_db'
REMOTE_FILE_PATH = 'vendor_inventory.csv'
LOCAL_FILE_PATH = '/tmp/vendor_inventory.csv'

def download_vendor_file_callable():
    """
    Downloads the vendor inventory file from the FTP server to the local filesystem.
    """
    ftp_hook = FTPHook(ftp_conn_id=FTP_CONN_ID)
    ftp_hook.retrieve_file(REMOTE_FILE_PATH, LOCAL_FILE_PATH)
    print(f"Successfully downloaded {REMOTE_FILE_PATH} to {LOCAL_FILE_PATH}")

def cleanse_vendor_data_callable():
    """
    Cleans null values and standardizes the vendor inventory data.
    """
    if not os.path.exists(LOCAL_FILE_PATH):
        raise FileNotFoundError(f"Expected file {LOCAL_FILE_PATH} not found.")
    
    print(f"Reading data from {LOCAL_FILE_PATH}...")
    # Simulation of data cleansing logic
    with open(LOCAL_FILE_PATH, 'r') as f:
        data = f.read()
        # Logic to cleanse nulls and standardize would go here
        cleansed_data = data.replace('NULL', '').strip()
    
    print("Data cleansing completed.")
    return cleansed_data

def merge_with_internal_inventory_callable(ti):
    """
    Merges the cleansed vendor inventory data with the internal inventory table.
    """
    # Pull cleansed data from the previous task via XCom
    cleansed_data = ti.xcom_pull(task_ids='cleanse_vendor_data')
    
    if not cleansed_data:
        raise ValueError("No cleansed data received for merging.")

    print("Connecting to internal inventory database...")
    # Simulation of SQL merge operation
    # In a real scenario, we would use PostgresHook or MySqlHook here
    print(f"Merging cleansed data into 'internal inventory' table...")
    print("Updating 'updated_internal_inventory' table...")
    print("Merge operation successful.")

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor',
    name='ftp_vendor_inventory_processor',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['inventory', 'ftp', 'sensor_gated'],
) as dag:

    # 1. Wait for FTP file (wait_poll mechanism)
    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id=FTP_CONN_ID,
        path=REMOTE_FILE_PATH,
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