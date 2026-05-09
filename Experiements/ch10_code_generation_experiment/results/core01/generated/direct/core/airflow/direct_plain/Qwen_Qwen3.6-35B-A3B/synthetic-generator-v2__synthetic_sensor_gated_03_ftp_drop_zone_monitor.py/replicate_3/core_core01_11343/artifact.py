from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, PythonSensor
from airflow.providers.ftp.hooks.ftp import FTPHook
import pandas as pd
import os
import logging
from sqlalchemy import create_engine

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='ftp_vendor_inventory_processor',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    doc_md='Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory.',
) as dag:

    def check_ftp_file(**kwargs):
        ftp_conn_id = 'ftp_default'
        hook = FTPHook(ftp_conn_id=ftp_conn_id)
        remote_path = 'vendor_inventory.csv'
        return hook.check_for_file(remote_path)

    wait_for_ftp_file = PythonSensor(
        task_id='wait_for_ftp_file',
        python_callable=check_ftp_file,
        poke_interval=30,
        timeout=300,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    def download_vendor_file(**kwargs):
        ftp_conn_id = 'ftp_default'
        hook = FTPHook(ftp_conn_id=ftp_conn_id)
        remote_path = 'vendor_inventory.csv'
        local_path = '/tmp/vendor_inventory.csv'
        hook.retrieve_file(remote_path, local_path)
        logging.info(f"Downloaded {remote_path} to {local_path}")
        return local_path

    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file,
    )

    def cleanse_vendor_data(**kwargs):
        local_path = '/tmp/vendor_inventory.csv'
        if not os.path.exists(local_path):
            raise FileNotFoundError(f"File not found at {local_path}")
        df = pd.read_csv(local_path)
        df = df.dropna()
        for col in df.select_dtypes(include='object').columns:
            df[col] = df[col].str.strip()
        cleansed_path = '/tmp/cleansed_vendor_inventory.csv'
        df.to_csv(cleansed_path, index=False)
        logging.info(f"Cleansed data saved to {cleansed_path}")
        return cleansed_path

    cleanse_vendor_data = PythonOperator(
        task_id='cleans_vendor_data',
        python_callable=cleans_vendor_data,
    )

    def merge_with_internal_inventory(**kwargs):
        cleansed_path = '/tmp/cleansed_vendor_inventory.csv'
        if not os.path.exists(cleansed_path):
            raise FileNotFoundError(f"Cleansed file not found at {cleansed_path}")
        cleansed_df = pd.read_csv(cleansed_path)

        db_conn_str = 'postgresql://user:password@host:5432/inventory_db'
        engine = create_engine(db_conn_str)

        internal_df = pd.read_sql('SELECT * FROM internal_inventory', engine)

        merged_df = pd.merge(internal_df, cleansed_df, on='sku', how='outer', suffixes=('_internal', '_vendor'))
        for col in cleansed_df.columns:
            if col != 'sku':
                merged_df[col] = merged_df[f'{col}_vendor'].combine_first(merged_df[f'{col}_internal'])
        merged_df = merged_df.drop(columns=[c for c in merged_df.columns if c.endswith('_internal') or c.endswith('_vendor')])

        merged_df.to_sql('updated_internal_inventory', engine, if_exists='replace', index=False)
        logging.info("Merged inventory updated successfully.")
        return 'updated_internal_inventory'

    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory,
    )

    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory