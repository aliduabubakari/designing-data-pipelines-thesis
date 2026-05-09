import os
import logging
from datetime import datetime, timedelta
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.providers.ftp.hooks.ftp import FTPHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def check_ftp_file(**context):
    """Wait for vendor_inventory.csv to appear on the FTP server."""
    # TODO: Replace 'ftp_default' with the actual FTP connection ID configured in Airflow
    hook = FTPHook(ftp_conn_id='ftp_default')
    files = hook.nlst('.')
    return 'vendor_inventory.csv' in files

def download_vendor_file(**context):
    """Download the vendor inventory file from FTP to local staging."""
    # TODO: Replace 'ftp_default' with the actual FTP connection ID
    hook = FTPHook(ftp_conn_id='ftp_default')
    local_path = '/tmp/vendor_inventory.csv'
    hook.retrieve_file('vendor_inventory.csv', local_path)
    logger.info(f"Successfully downloaded vendor_inventory.csv to {local_path}")
    return local_path

def cleanse_vendor_data(**context):
    """Clean null values and standardize the vendor inventory data."""
    input_path = '/tmp/vendor_inventory.csv'
    output_path = '/tmp/cleansed_vendor_inventory.csv'

    df = pd.read_csv(input_path)
    df = df.dropna()
    for col in df.select_dtypes(include=['object']).columns:
        df[col] = df[col].str.strip()
    df.to_csv(output_path, index=False)
    logger.info(f"Cleansed vendor data saved to {output_path}")
    return output_path

def merge_with_internal_inventory(**context):
    """Merge cleansed vendor inventory data with internal inventory records."""
    cleansed_path = '/tmp/cleansed_vendor_inventory.csv'
    df_vendor = pd.read_csv(cleansed_path)

    # TODO: Replace 'internal_db_default' with the actual database connection ID
    # TODO: Define exact merge strategy (e.g., upsert, overwrite, append) and target table name
    hook = PostgresHook(postgres_conn_id='internal_db_default')
    engine = hook.get_sqlalchemy_engine()

    df_vendor.to_sql('temp_vendor_data', engine, if_exists='replace', index=False)

    merge_query = """
        MERGE INTO internal_inventory AS target
        USING temp_vendor_data AS source
        ON target.product_id = source.product_id
        WHEN MATCHED THEN
            UPDATE SET target.quantity = source.quantity, target.updated_at = CURRENT_TIMESTAMP
        WHEN NOT MATCHED THEN
            INSERT (product_id, quantity, updated_at)
            VALUES (source.product_id, source.quantity, CURRENT_TIMESTAMP);
    """
    with engine.connect() as conn:
        conn.execute(merge_query)
        conn.commit()

    logger.info("Successfully merged vendor data into internal_inventory.")

with DAG(
    dag_id='ftp_vendor_inventory_processor',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['inventory', 'ftp', 'batch']
) as dag:

    wait_for_ftp_file = PythonSensor(
        task_id='wait_for_ftp_file',
        python_callable=check_ftp_file,
        poke_interval=30,
        timeout=300,
    )

    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file,
    )

    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data,
    )

    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory,
    )

    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory