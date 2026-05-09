from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator
import ftplib
import os
import pandas as pd
from sqlalchemy import create_engine


# --- Assumptions for missing details ---
# FTP connection details (to be replaced with real values or Airflow connections)
FTP_HOST = "ftp.example.com"
FTP_USER = "user"
FTP_PASSWORD = "password"
FTP_REMOTE_FILE = "vendor_inventory.csv"
LOCAL_STAGING_PATH = "/tmp/vendor_inventory.csv"

# Database connection (replace with real Airflow connection ID or URI)
DB_CONNECTION_URI = "sqlite:///inventory.db"  # Example; use your actual DB


class FTPFileSensor(BaseSensorOperator):
    def __init__(self, ftp_host, ftp_user, ftp_password, remote_filename, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.ftp_host = ftp_host
        self.ftp_user = ftp_user
        self.ftp_password = ftp_password
        self.remote_filename = remote_filename

    def poke(self, context):
        try:
            with ftplib.FTP(self.ftp_host) as ftp:
                ftp.login(user=self.ftp_user, passwd=self.ftp_password)
                files = ftp.nlst()
                return self.remote_filename in files
        except Exception as e:
            self.log.warning(f"FTP check failed: {e}")
            return False


def download_vendor_file_callable(**context):
    with ftplib.FTP(FTP_HOST) as ftp:
        ftp.login(user=FTP_USER, passwd=FTP_PASSWORD)
        with open(LOCAL_STAGING_PATH, 'wb') as f:
            ftp.retrbinary(f"RETR {FTP_REMOTE_FILE}", f.write)


def cleanse_vendor_data_callable(**context):
    df = pd.read_csv(LOCAL_STAGING_PATH)
    # Clean nulls and standardize
    df = df.dropna()
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    df.to_csv(LOCAL_STAGING_PATH, index=False)


def merge_with_internal_inventory_callable(**context):
    # Load cleansed vendor data
    vendor_df = pd.read_csv(LOCAL_STAGING_PATH)

    # Connect to internal inventory DB
    engine = create_engine(DB_CONNECTION_URI)
    internal_df = pd.read_sql("SELECT * FROM internal_inventory", engine)

    # Simple merge: outer join on 'product_id' (assumed key)
    merged_df = internal_df.merge(vendor_df, on='product_id', how='outer', suffixes=('_internal', '_vendor'))

    # Write back to DB (replace table or upsert as needed)
    merged_df.to_sql("updated_internal_inventory", engine, if_exists='replace', index=False)


default_args = {
    'owner': 'data-eng',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    dag_id='ftp_vendor_inventory_processor',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory.',
    tags=['inventory', 'ftp', 'sensor_gated'],
) as dag:

    wait_for_ftp_file = FTPFileSensor(
        task_id='wait_for_ftp_file',
        ftp_host=FTP_HOST,
        ftp_user=FTP_USER,
        ftp_password=FTP_PASSWORD,
        remote_filename=FTP_REMOTE_FILE,
        poke_interval=30,
        timeout=300,
    )

    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_callable,
    )

    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_callable,
    )

    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_callable,
    )

    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory