import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.providers.ftp.hooks.ftp import FTPHook
import pandas as pd
import tempfile

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def download_vendor_file_func(**kwargs):
    ftp_hook = FTPHook(ftp_conn_id='ftp_default')
    local_path = '/tmp/vendor_inventory.csv'
    ftp_hook.retrieve_file('vendor_inventory.csv', local_path)
    return local_path

def cleanse_vendor_data_func(**kwargs):
    ti = kwargs['ti']
    file_path = ti.xcom_pull(task_ids='download_vendor_file')
    df = pd.read_csv(file_path)
    df_cleansed = df.dropna()
    cleansed_data_path = '/tmp/cleansed_vendor_data.csv'
    df_cleansed.to_csv(cleansed_data_path, index=False)
    return cleansed_data_path

def merge_with_internal_inventory_func(**kwargs):
    ti = kwargs['ti']
    cleansed_data_path = ti.xcom_pull(task_ids='cleanse_vendor_data')
    df_vendor = pd.read_csv(cleansed_data_path)
    # Assuming database connection details are set in Airflow connections
    # This is a placeholder for actual database merge operation
    print(f"Merging {len(df_vendor)} vendor records with internal inventory")
    # Actual implementation would involve database operations
    return "merge_completed"

with DAG(
    'ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory',
    schedule_interval='@daily',
    catchup=False,
) as dag:

    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        path='vendor_inventory.csv',
        ftp_conn_id='ftp_default',
        poke_interval=30,
        timeout=300,
        mode='poke'
    )

    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_func,
    )

    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_func,
    )

    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_func,
    )

    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory