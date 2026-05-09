from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.providers.ftp.hooks.ftp import FTPHook
import pandas as pd
import os
import tempfile

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'ftp_vendor_inventory_processor',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Wait for a vendor inventory file on FTP, download it, cleanse the vendor data, and merge it with internal inventory records',
    tags=['inventory', 'ftp', 'batch'],
)

def download_vendor_file(**context):
    """Download the vendor inventory file from FTP to local filesystem."""
    ftp_conn_id = 'ftp_default'  # Default FTP connection ID
    remote_path = 'vendor_inventory.csv'
    local_path = '/tmp/vendor_inventory.csv'
    
    ftp_hook = FTPHook(ftp_conn_id=ftp_conn_id)
    
    # Ensure the local directory exists
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    
    # Download the file
    ftp_hook.retrieve_file(remote_path, local_path)
    
    return local_path

def cleanse_vendor_data(**context):
    """Clean null values and standardize the vendor inventory data."""
    input_file = '/tmp/vendor_inventory.csv'
    
    # Read the CSV file
    df = pd.read_csv(input_file)
    
    # Clean null values - fill with appropriate defaults
    for column in df.columns:
        if df[column].dtype == 'object':
            df[column].fillna('UNKNOWN', inplace=True)
        else:
            df[column].fillna(0, inplace=True)
    
    # Standardize string columns (convert to uppercase)
    string_columns = df.select_dtypes(include=['object']).columns
    for column in string_columns:
        df[column] = df[column].str.upper()
    
    # Save cleansed data
    cleansed_file = '/tmp/cleansed_vendor_inventory.csv'
    df.to_csv(cleansed_file, index=False)
    
    return cleansed_file

def merge_with_internal_inventory(**context):
    """Merge the cleansed vendor inventory data with the internal inventory table."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    
    # Get the cleansed data file path
    cleansed_file = '/tmp/cleansed_vendor_inventory.csv'
    
    # Read cleansed data
    vendor_df = pd.read_csv(cleansed_file)
    
    # Connect to internal database
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Read internal inventory
    internal_df = pd.read_sql('SELECT * FROM internal_inventory', pg_hook.get_sqlalchemy_engine())
    
    # Merge strategy: outer join on common columns (assuming 'product_id' as key)
    # This is a basic merge - in production, this would be more sophisticated
    merged_df = pd.merge(
        internal_df, 
        vendor_df, 
        on='product_id', 
        how='outer',
        suffixes=('_internal', '_vendor')
    )
    
    # Update the internal inventory table
    # First, create a temporary table
    merged_df.to_sql(
        'temp_updated_inventory',
        pg_hook.get_sqlalchemy_engine(),
        if_exists='replace',
        index=False
    )
    
    # Then update the main table (simplified approach)
    pg_hook.run("""
        DROP TABLE IF EXISTS internal_inventory_backup;
        CREATE TABLE internal_inventory_backup AS SELECT * FROM internal_inventory;
        DROP TABLE internal_inventory;
        ALTER TABLE temp_updated_inventory RENAME TO internal_inventory;
    """)
    
    return "Internal inventory updated successfully"

# Task 1: Wait for FTP file
wait_for_ftp_file = FTPSensor(
    task_id='wait_for_ftp_file',
    ftp_conn_id='ftp_default',
    path='vendor_inventory.csv',
    poke_interval=30,
    timeout=300,
    mode='poke',
    dag=dag,
)

# Task 2: Download vendor file
download_vendor_file_task = PythonOperator(
    task_id='download_vendor_file',
    python_callable=download_vendor_file,
    dag=dag,
)

# Task 3: Cleanse vendor data
cleanse_vendor_data_task = PythonOperator(
    task_id='cleanse_vendor_data',
    python_callable=cleanse_vendor_data,
    dag=dag,
)

# Task 4: Merge with internal inventory
merge_with_internal_inventory_task = PythonOperator(
    task_id='merge_with_internal_inventory',
    python_callable=merge_with_internal_inventory,
    dag=dag,
)

# Define dependencies
wait_for_ftp_file >> download_vendor_file_task >> cleanse_vendor_data_task >> merge_with_internal_inventory_task