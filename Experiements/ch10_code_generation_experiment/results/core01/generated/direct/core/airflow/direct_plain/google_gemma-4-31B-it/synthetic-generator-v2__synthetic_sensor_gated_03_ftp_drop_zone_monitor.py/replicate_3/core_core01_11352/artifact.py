from datetime import datetime, timedelta
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.ftp import FTPSensor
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
    Downloads the vendor inventory file from FTP to a local temporary path.
    """
    ftp_conn_id = 'ftp_default'
    remote_path = 'vendor_inventory.csv'
    local_path = '/tmp/vendor_inventory.csv'
    
    ftp_hook = FTPHook(ftp_conn_id=ftp_conn_id)
    ftp_hook.retrieve_file(remote_path, local_path)
    print(f"Successfully downloaded {remote_path} to {local_path}")
    return local_path

def cleanse_vendor_data_callable():
    """
    Cleans null values and standardizes the vendor inventory data.
    """
    input_path = '/tmp/vendor_inventory.csv'
    output_path = '/tmp/cleansed_vendor_data.csv'
    
    df = pd.read_csv(input_path)
    # Standardize: Remove nulls and strip whitespace from strings
    df = df.dropna().apply(lambda x: x.str.strip() if x.dtype == "object" else x)
    
    df.to_csv(output_path, index=False)
    print(f"Data cleansed and saved to {output_path}")
    return output_path

def merge_with_internal_inventory_callable():
    """
    Merges the cleansed vendor inventory data with the internal inventory table.
    """
    cleansed_path = '/tmp/cleansed_vendor_data.csv'
    # In a real scenario, we would use a PostgresHook or MySqlHook to fetch 'internal inventory'
    # and perform the merge via SQL or Pandas.
    print(f"Reading cleansed data from {cleansed_path}")
    df_vendor = pd.read_csv(cleansed_path)
    
    # Mocking the merge process with the internal database
    print("Connecting to internal inventory database...")
    print("Merging vendor data into updated_internal_inventory table...")
    # Logic: INSERT INTO updated_internal_inventory SELECT * FROM df_vendor ...
    
    print("Merge completed successfully.")

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor',
    name='ftp_vendor_inventory_processor',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['inventory', 'vendor'],
) as dag:

    # 1. Wait for FTP file (Mechanism: wait_poll)
    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',
        path='vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
        mode='poke'
    )

    # 2. Download vendor file (Mechanism: python_callable)
    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_callable,
    )

    # 3. Cleanse vendor data (Mechanism: python_callable)
    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_callable,
    )

    # 4. Merge with internal inventory (Mechanism: python_callable / sql_query)
    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_callable,
    )

    # Define dependencies
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory