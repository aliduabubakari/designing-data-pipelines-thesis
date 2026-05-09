from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator
import ftplib
import os
import pandas as pd
from sqlalchemy import create_engine


# Assume these are defined in Airflow connections or environment variables
FTP_HOST = "ftp.vendor.com"
FTP_USER = "vendor_user"
FTP_PASSWORD = "vendor_pass"
FTP_REMOTE_PATH = "vendor_inventory.csv"
LOCAL_STAGING_PATH = "/tmp/vendor_inventory.csv"
DATABASE_CONN_ID = "internal_inventory_db"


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
            ftp.retrbinary(f"RETR {FTP_REMOTE_PATH}", f.write)


def cleanse_vendor_data_callable(**context):
    df = pd.read_csv(LOCAL_STAGING_PATH)
    # Standardize and clean nulls
    df = df.fillna("")
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    df.to_csv(LOCAL_STAGING_PATH, index=False)


def merge_with_internal_inventory_callable(**context):
    # Load cleansed data
    vendor_df = pd.read_csv(LOCAL_STAGING_PATH)

    # Connect to internal DB
    engine = create_engine(f"postgresql://user:pass@localhost/inventory")  # Adjust as needed
    internal_df = pd.read_sql("SELECT * FROM internal_inventory", engine)

    # Simple upsert-like merge (example: update existing, append new)
    merged_df = pd.concat([internal_df, vendor_df]).drop_duplicates(
        subset=["product_id"], keep="last"
    )

    merged_df.to_sql("updated_internal_inventory", engine, if_exists="replace", index=False)


default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="ftp_vendor_inventory_processor",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    description="Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory.",
) as dag:

    wait_for_ftp_file = FTPFileSensor(
        task_id="wait_for_ftp_file",
        ftp_host=FTP_HOST,
        ftp_user=FTP_USER,
        ftp_password=FTP_PASSWORD,
        remote_filename=FTP_REMOTE_PATH,
        poke_interval=30,
        timeout=300,
    )

    download_vendor_file = PythonOperator(
        task_id="download_vendor_file",
        python_callable=download_vendor_file_callable,
    )

    cleanse_vendor_data = PythonOperator(
        task_id="cleanse_vendor_data",
        python_callable=cleanse_vendor_data_callable,
    )

    merge_with_internal_inventory = PythonOperator(
        task_id="merge_with_internal_inventory",
        python_callable=merge_with_internal_inventory_callable,
    )

    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory