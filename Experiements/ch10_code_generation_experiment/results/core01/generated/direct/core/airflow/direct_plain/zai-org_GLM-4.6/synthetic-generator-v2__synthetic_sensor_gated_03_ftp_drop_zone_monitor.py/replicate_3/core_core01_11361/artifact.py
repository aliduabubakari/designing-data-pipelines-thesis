from __future__ import annotations

import os
import pandas as pd
from datetime import datetime, timedelta
from ftplib import FTP
from typing import Any

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.utils.retries import retry_delay

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

# FTP Configuration (using environment variables for security)
FTP_HOST = os.getenv("FTP_HOST", "ftp.example.com")
FTP_USER = os.getenv("FTP_USER", "anonymous")
FTP_PASS = os.getenv("FTP_PASS", "anonymous@example.com")
FTP_PATH = os.getenv("FTP_PATH", "/")
VENDOR_FILE = "vendor_inventory.csv"
LOCAL_FILE_PATH = "/tmp/vendor_inventory.csv"
CLEANSED_FILE_PATH = "/tmp/cleansed_vendor_inventory.csv"


def download_vendor_file_from_ftp(**context: Any) -> None:
    """Download vendor inventory file from FTP server."""
    try:
        with FTP(FTP_HOST) as ftp:
            ftp.login(user=FTP_USER, passwd=FTP_PASS)
            if FTP_PATH != "/":
                ftp.cwd(FTP_PATH)
            
            # Download the file
            with open(LOCAL_FILE_PATH, "wb") as local_file:
                ftp.retrbinary(f"RETR {VENDOR_FILE}", local_file.write)
            
            print(f"Successfully downloaded {VENDOR_FILE} to {LOCAL_FILE_PATH}")
    except Exception as e:
        raise Exception(f"Failed to download file from FTP: {str(e)}")


def cleanse_vendor_data(**context: Any) -> None:
    """Clean null values and standardize vendor inventory data."""
    try:
        # Read the downloaded CSV file
        df = pd.read_csv(LOCAL_FILE_PATH)
        
        # Basic data cleansing
        # Remove rows with all null values
        df = df.dropna(how="all")
        
        # Fill null values in numeric columns with 0
        numeric_columns = df.select_dtypes(include=["number"]).columns
        df[numeric_columns] = df[numeric_columns].fillna(0)
        
        # Fill null values in string columns with "Unknown"
        string_columns = df.select_dtypes(include=["object"]).columns
        df[string_columns] = df[string_columns].fillna("Unknown")
        
        # Standardize string columns (strip whitespace and convert to uppercase)
        for col in string_columns:
            df[col] = df[col].astype(str).str.strip().str.upper()
        
        # Save cleansed data
        df.to_csv(CLEANSED_FILE_PATH, index=False)
        print(f"Successfully cleansed data and saved to {CLEANSED_FILE_PATH}")
        
    except Exception as e:
        raise Exception(f"Failed to cleanse vendor data: {str(e)}")


def merge_with_internal_inventory(**context: Any) -> None:
    """Merge cleansed vendor inventory data with internal inventory table."""
    try:
        # Read cleansed vendor data
        vendor_df = pd.read_csv(CLEANSED_FILE_PATH)
        
        # This is a placeholder for database operations
        # In a real implementation, you would:
        # 1. Connect to your database using appropriate connection
        # 2. Read internal inventory table
        # 3. Perform merge operation based on business logic
        # 4. Write back to database
        
        # For demonstration, we'll simulate the merge
        print("Simulating merge with internal inventory...")
        print(f"Vendor data shape: {vendor_df.shape}")
        
        # Example merge logic (would be customized based on actual requirements)
        # internal_df = pd.read_sql("SELECT * FROM internal_inventory", connection)
        # merged_df = pd.merge(internal_df, vendor_df, on="product_id", how="outer")
        # merged_df.to_sql("updated_internal_inventory", connection, if_exists="replace")
        
        # For now, just log the operation
        print("Merge operation completed successfully")
        
    except Exception as e:
        raise Exception(f"Failed to merge with internal inventory: {str(e)}")


with DAG(
    dag_id="ftp_vendor_inventory_processor",
    doc_md="""
    ### FTP Vendor Inventory Processor
    
    This pipeline monitors an FTP server for vendor inventory files, downloads them,
    cleanses the data, and merges it with internal inventory records.
    
    **Steps:**
    1. Wait for vendor inventory file on FTP
    2. Download the file to local storage
    3. Cleanse and standardize the data
    4. Merge with internal inventory table
    """,
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["inventory", "ftp", "vendor"],
) as dag:
    
    # Task 1: Wait for FTP file
    wait_for_ftp_file = FTPSensor(
        task_id="wait_for_ftp_file",
        ftp_conn_id="ftp_default",  # Assumes FTP connection is configured in Airflow
        path=FTP_PATH,
        file_pattern=VENDOR_FILE,
        poke_interval=30,
        timeout=300,
        mode="poke",
        soft_fail=False,
    )
    
    # Task 2: Download vendor file
    download_vendor_file = PythonOperator(
        task_id="download_vendor_file",
        python_callable=download_vendor_file_from_ftp,
    )
    
    # Task 3: Cleanse vendor data
    cleanse_vendor_data = PythonOperator(
        task_id="cleanse_vendor_data",
        python_callable=cleanse_vendor_data,
    )
    
    # Task 4: Merge with internal inventory
    merge_with_internal_inventory = PythonOperator(
        task_id="merge_with_internal_inventory",
        python_callable=merge_with_internal_inventory,
    )
    
    # Define task dependencies
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory