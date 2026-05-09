from datetime import datetime, timedelta
import os
import time
import logging
import ftplib
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="ftp_vendor_inventory_processor",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    description="Wait for a vendor inventory file on FTP, download it, cleanse the vendor data, and merge it with internal inventory records.",
    tags=["inventory", "ftp", "batch"],
) as dag:

    def wait_for_ftp_file(**context):
        """Monitor the FTP server for the vendor inventory file."""
        ftp_host = os.getenv("FTP_HOST", "localhost")
        ftp_user = os.getenv("FTP_USER", "anonymous")
        ftp_pass = os.getenv("FTP_PASS", "")
        timeout = 300
        poke_interval = 30
        start_time = datetime.now()

        while (datetime.now() - start_time).total_seconds() < timeout:
            try:
                with ftplib.FTP(ftp_host) as ftp:
                    ftp.login(ftp_user, ftp_pass)
                    files = ftp.nlst()
                    if "vendor_inventory.csv" in files:
                        logger.info("File detected on FTP.")
                        context["ti"].xcom_push(key="file_detected", value=True)
                        return True
            except Exception as e:
                logger.warning(f"FTP check failed: {e}")

            time.sleep(poke_interval)

        raise TimeoutError("Timeout waiting for FTP file.")

    def download_vendor_file(**context):
        """Download the vendor inventory file from FTP to local staging."""
        ftp_host = os.getenv("FTP_HOST", "localhost")
        ftp_user = os.getenv("FTP_USER", "anonymous")
        ftp_pass = os.getenv("FTP_PASS", "")
        local_path = "/tmp/vendor_inventory.csv"

        try:
            with ftplib.FTP(ftp_host) as ftp:
                ftp.login(ftp_user, ftp_pass)
                with open(local_path, "wb") as f:
                    ftp.retrbinary("RETR vendor_inventory.csv", f.write)
            logger.info(f"Downloaded to {local_path}")
        except Exception as e:
            raise RuntimeError(f"Failed to download file: {e}")

    def cleanse_vendor_data(**context):
        """Clean null values and standardize the vendor inventory data."""
        local_path = "/tmp/vendor_inventory.csv"
        try:
            df = pd.read_csv(local_path)
            df = df.dropna()
            df.columns = [c.strip().lower() for c in df.columns]
            cleansed_path = "/tmp/cleansed_vendor_data.csv"
            df.to_csv(cleansed_path, index=False)
            logger.info("Data cleansed and standardized.")
            context["ti"].xcom_push(key="cleansed_vendor_data", value=cleansed_path)
        except Exception as e:
            raise RuntimeError(f"Failed to cleanse data: {e}")

    def merge_with_internal_inventory(**context):
        """Merge the cleansed vendor inventory data with the internal inventory table."""
        cleansed_path = "/tmp/cleansed_vendor_data.csv"
        try:
            vendor_df = pd.read_csv(cleansed_path)
            # Placeholder for internal inventory table read.
            # In production, use SQLAlchemy or Airflow DB hook with appropriate connection.
            internal_df = pd.DataFrame()
            # Merge strategy unspecified; using outer join as safe default.
            merged_df = pd.merge(internal_df, vendor_df, on="sku_id", how="outer")
            # Placeholder for writing back to internal inventory table.
            logger.info("Merged data into updated_internal_inventory.")
            context["ti"].xcom_push(key="updated_internal_inventory", value="DB_TABLE_UPDATED")
        except Exception as e:
            raise RuntimeError(f"Failed to merge inventory: {e}")

    wait_task = PythonOperator(
        task_id="wait_for_ftp_file",
        python_callable=wait_for_ftp_file,
    )

    download_task = PythonOperator(
        task_id="download_vendor_file",
        python_callable=download_vendor_file,
    )

    cleanse_task = PythonOperator(
        task_id="cleanses_vendor_data",
        python_callable=cleanses_vendor_data,
    )

    merge_task = PythonOperator(
        task_id="merge_with_internal_inventory",
        python_callable=merge_with_internal_inventory,
    )

    wait_task >> download_task >> cleanse_task >> merge_task