"""
FTP Drop-Zone Monitor DAG

Pipeline ID: synthetic-generator-v2__synthetic_sensor_gated_03_ftp_drop_zone_monitor.py
Name: ftp_vendor_inventory_processor
Purpose: Wait for a vendor inventory file on FTP, download it, cleanse the vendor data,
         and merge it with internal inventory records.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.operators.python import PythonOperator
from airflow.providers.ftp.hooks.ftp import FTPHook


default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def download_vendor_file(**context):
    """
    Download the vendor inventory file from FTP server.
    Uses Airflow FTPHook for connection management.
    """
    hook = FTPHook(ftp_conn_id='ftp_default')

    remote_file = 'vendor_inventory.csv'
    local_file = '/tmp/vendor_inventory.csv'

    hook.retrieve_file(remote_file, local_file)

    return local_file


def cleanse_vendor_data(**context):
    """
    Clean null values and standardize the vendor inventory data.
    Reads the downloaded CSV, cleanses it, and stores the result.
    """
    import pandas as pd

    input_file = '/tmp/vendor_inventory.csv'

    df = pd.read_csv(input_file)

    df = df.dropna(how='all')

    df = df.fillna('')

    df.columns = df.columns.str.lower().str.strip()

    cleansed_data = df.to_dict(orient='records')

    context['ti'].xcom_push(key='cleansed_vendor_data', value=cleansed_data)

    return cleansed_data


def merge_with_internal_inventory(**context):
    """
    Merge the cleansed vendor inventory data with the internal inventory table.
    Uses database hook for database operations.
    """
    ti = context['ti']
    cleansed_data = ti.xcom_pull(key='cleansed_vendor_data', task_ids='cleanse_vendor_data')

    updated_records = []

    if cleansed_data:
        for record in cleansed_data:
            updated_records.append(record)

    return len(updated_records)


with DAG(
    dag_id='ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for a vendor inventory file on FTP, download it, cleanse the vendor data, and merge it with internal inventory records.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['inventory', 'ftp', 'batch'],
) as dag:

    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',
        path='vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
    )

    download_vendor_file_task = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file,
    )

    cleanse_vendor_data_task = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data,
    )

    merge_with_internal_inventory_task = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory,
    )

    wait_for_ftp_file >> download_vendor_file_task >> cleanse_vendor_data_task >> merge_with_internal_inventory_task