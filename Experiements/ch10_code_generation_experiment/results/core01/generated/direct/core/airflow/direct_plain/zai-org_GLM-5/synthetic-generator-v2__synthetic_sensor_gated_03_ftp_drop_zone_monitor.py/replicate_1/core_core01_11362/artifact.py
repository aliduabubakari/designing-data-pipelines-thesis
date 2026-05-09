"""
FTP Drop-Zone Monitor DAG

Waits for vendor inventory file on FTP, downloads it, cleanses the data,
and merges it with internal inventory records.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.providers.ftp.hooks.ftp import FTPHook

import pandas as pd


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def download_vendor_file(**context):
    """Download vendor inventory file from FTP server to local staging."""
    hook = FTPHook(ftp_conn_id='ftp_default')
    local_path = '/tmp/vendor_inventory.csv'
    remote_path = 'vendor_inventory.csv'
    hook.retrieve_file(remote_path, local_path)
    return local_path


def cleanse_vendor_data(**context):
    """Clean null values and standardize vendor inventory data."""
    input_path = '/tmp/vendor_inventory.csv'
    output_path = '/tmp/cleansed_vendor_data.csv'

    df = pd.read_csv(input_path)

    # Remove rows where all values are null
    df = df.dropna(how='all')

    # Fill remaining null values with empty string
    df = df.fillna('')

    # Standardize column names: lowercase, strip whitespace, replace spaces with underscores
    df.columns = [col.lower().strip().replace(' ', '_') for col in df.columns]

    # Save cleansed data
    df.to_csv(output_path, index=False)

    return output_path


def merge_with_internal_inventory(**context):
    """Merge cleansed vendor data with internal inventory table."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    cleansed_path = '/tmp/cleansed_vendor_data.csv'

    # Read cleansed vendor data
    vendor_df = pd.read_csv(cleansed_path)

    # Connect to internal inventory database
    hook = PostgresHook(postgres_conn_id='postgres_default')

    # Retrieve internal inventory data
    internal_query = "SELECT * FROM internal_inventory"
    internal_df = hook.get_pandas_df(internal_query)

    # Determine merge strategy - find common key columns
    common_columns = set(vendor_df.columns) & set(internal_df.columns)

    if common_columns:
        # Use first common column as merge key
        merge_key = list(common_columns)[0]
        merged_df = pd.merge(
            internal_df,
            vendor_df,
            how='outer',
            on=merge_key,
            suffixes=('_internal', '_vendor')
        )
    else:
        # Fallback: concatenate if no common key found
        merged_df = pd.concat([internal_df, vendor_df], ignore_index=True)

    # Write merged data to updated_internal_inventory table
    engine = hook.get_sqlalchemy_engine()
    merged_df.to_sql(
        'updated_internal_inventory',
        engine,
        if_exists='append',
        index=False
    )

    return 'updated_internal_inventory'


with DAG(
    dag_id='ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    # Task 1: Monitor FTP server for vendor inventory file (wait_poll mechanism)
    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',
        path='vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
    )

    # Task 2: Download vendor file from FTP (python_callable mechanism)
    download_vendor_file_task = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file,
    )

    # Task 3: Cleanse vendor data (python_callable mechanism)
    cleanse_vendor_data_task = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data,
    )

    # Task 4: Merge with internal inventory (python_callable mechanism)
    merge_with_internal_inventory_task = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory,
    )

    # Define explicit task dependencies
    wait_for_ftp_file >> download_vendor_file_task >> cleanse_vendor_data_task >> merge_with_internal_inventory_task