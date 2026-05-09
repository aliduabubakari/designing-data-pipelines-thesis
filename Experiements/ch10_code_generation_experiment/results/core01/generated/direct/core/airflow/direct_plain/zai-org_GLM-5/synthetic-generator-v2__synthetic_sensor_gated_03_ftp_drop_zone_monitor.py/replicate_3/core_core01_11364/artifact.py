"""
FTP Drop-Zone Monitor DAG

Pipeline ID: synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor.py
Purpose: Wait for a vendor inventory file on FTP, download it, cleanse the vendor data,
         and merge it with internal inventory records.
"""

from datetime import datetime, timedelta
import logging
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.providers.ftp.hooks.ftp import FTPHook

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

FTP_CONN_ID = 'ftp_default'
INVENTORY_DB_CONN_ID = 'inventory_db'
REMOTE_FILE_PATH = 'vendor_inventory.csv'
LOCAL_FILE_PATH = '/tmp/vendor_inventory.csv'
CLEANSED_FILE_PATH = '/tmp/cleansed_vendor_data.csv'


def download_vendor_file(**context):
    """
    Download vendor inventory file from FTP server to local filesystem.
    """
    hook = FTPHook(ftp_conn_id=FTP_CONN_ID)
    
    # Ensure local directory exists
    os.makedirs(os.path.dirname(LOCAL_FILE_PATH), exist_ok=True)
    
    # Download file from FTP
    hook.retrieve_file(REMOTE_FILE_PATH, LOCAL_FILE_PATH)
    logger.info(f"Downloaded {REMOTE_FILE_PATH} to {LOCAL_FILE_PATH}")
    
    return LOCAL_FILE_PATH


def cleanse_vendor_data(**context):
    """
    Clean null values and standardize vendor inventory data.
    """
    import pandas as pd
    
    # Read the raw vendor inventory file
    df = pd.read_csv(LOCAL_FILE_PATH)
    logger.info(f"Read {len(df)} rows from {LOCAL_FILE_PATH}")
    
    # Remove rows with null values
    df_cleaned = df.dropna()
    logger.info(f"After null removal: {len(df_cleaned)} rows")
    
    # Standardize column names: lowercase, replace spaces with underscores
    df_cleaned.columns = [
        col.lower().strip().replace(' ', '_').replace('-', '_')
        for col in df_cleaned.columns
    ]
    
    # Remove duplicate rows
    df_cleaned = df_cleaned.drop_duplicates()
    logger.info(f"After deduplication: {len(df_cleaned)} rows")
    
    # Save cleansed data
    df_cleaned.to_csv(CLEANSED_FILE_PATH, index=False)
    logger.info(f"Cleansed data saved to {CLEANSED_FILE_PATH}")
    
    return CLEANSED_FILE_PATH


def merge_with_internal_inventory(**context):
    """
    Merge cleansed vendor inventory data with internal inventory table.
    """
    import pandas as pd
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    
    # Read cleansed vendor data
    vendor_df = pd.read_csv(CLEANSED_FILE_PATH)
    logger.info(f"Loaded {len(vendor_df)} cleansed vendor records")
    
    # Connect to internal inventory database
    hook = PostgresHook(postgres_conn_id=INVENTORY_DB_CONN_ID)
    
    # Fetch current internal inventory
    internal_inventory_query = "SELECT * FROM internal_inventory"
    internal_df = hook.get_pandas_df(internal_inventory_query)
    logger.info(f"Loaded {len(internal_df)} internal inventory records")
    
    # Perform merge operation (upsert strategy)
    # Assuming vendor data has 'sku' column as the key
    # and internal inventory has matching structure
    
    # Create a temporary table for vendor data
    temp_table = 'temp_vendor_inventory'
    vendor_df.to_sql(
        temp_table,
        hook.get_sqlalchemy_engine(),
        if_exists='replace',
        index=False
    )
    
    # Execute merge/upsert using SQL
    merge_sql = """
        INSERT INTO internal_inventory (sku, quantity, vendor_name, last_updated)
        SELECT sku, quantity, vendor_name, CURRENT_TIMESTAMP
        FROM temp_vendor_inventory
        ON CONFLICT (sku) DO UPDATE SET
            quantity = EXCLUDED.quantity,
            vendor_name = EXCLUDED.vendor_name,
            last_updated = CURRENT_TIMESTAMP
    """
    hook.run(merge_sql)
    
    # Clean up temporary table
    hook.run(f"DROP TABLE IF EXISTS {temp_table}")
    
    # Get count of updated records
    result = hook.get_first("SELECT COUNT(*) FROM internal_inventory")
    final_count = result[0] if result else 0
    logger.info(f"Internal inventory now has {final_count} records")
    
    return 'updated_internal_inventory'


with DAG(
    dag_id='ftp_vendor_inventory_processor',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    description='Wait for a vendor inventory file on FTP, download it, cleanse the vendor data, '
                'and merge it with internal inventory records.',
    tags=['inventory', 'ftp', 'vendor', 'sensor_gated'],
    doc_md="""
    ## FTP Vendor Inventory Processor
    
    This DAG monitors an FTP server for vendor inventory files, processes them,
    and merges the data with internal inventory records.
    
    ### Dependencies
    - FTP connection: `ftp_default`
    - PostgreSQL connection: `inventory_db`
    
    ### Flow
    1. Wait for vendor_inventory.csv on FTP server
    2. Download file to local staging
    3. Cleanse data (remove nulls, standardize columns)
    4. Merge with internal inventory table
    """,
) as dag:

    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id=FTP_CONN_ID,
        path=REMOTE_FILE_PATH,
        poke_interval=30,
        timeout=300,
        mode='poke',
        doc_md='Monitor FTP server for vendor inventory file availability.',
    )

    download_vendor_file_task = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file,
        doc_md='Download vendor inventory file from FTP server to local filesystem.',
    )

    cleanse_vendor_data_task = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data,
        doc_md='Clean null values and standardize vendor inventory data format.',
    )

    merge_with_internal_inventory_task = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory,
        doc_md='Merge cleansed vendor data with internal inventory database table.',
    )

    # Define explicit task dependencies
    wait_for_ftp_file >> download_vendor_file_task >> cleanse_vendor_data_task >> merge_with_internal_inventory_task