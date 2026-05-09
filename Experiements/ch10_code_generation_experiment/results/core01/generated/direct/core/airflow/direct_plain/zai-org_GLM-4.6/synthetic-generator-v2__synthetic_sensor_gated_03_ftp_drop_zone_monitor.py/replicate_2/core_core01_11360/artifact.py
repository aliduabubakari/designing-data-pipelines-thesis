from __future__ import annotations

import os
import tempfile
from datetime import datetime, timedelta
from ftplib import FTP
from typing import Any

import pandas as pd
from airflow.decorators import task
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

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

# Create the DAG
with DAG(
    dag_id="ftp_vendor_inventory_processor",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["inventory", "ftp", "vendor"],
    description="Wait for a vendor inventory file on FTP, download it, cleanse the vendor data, and merge it with internal inventory records.",
) as dag:
    
    # Configuration constants
    FTP_HOST = os.environ.get("FTP_HOST", "ftp.example.com")
    FTP_USER = os.environ.get("FTP_USER", "anonymous")
    FTP_PASS = os.environ.get("FTP_PASS", "anonymous@example.com")
    FTP_FILE_PATH = "vendor_inventory.csv"
    LOCAL_FILE_PATH = "/tmp/vendor_inventory.csv"
    POSTGRES_CONN_ID = "postgres_default"
    
    def wait_for_ftp_file(**context: Any) -> bool:
        """
        Monitor the FTP server for the vendor inventory file.
        Returns True if file is found, False otherwise.
        """
        try:
            ftp = FTP(FTP_HOST)
            ftp.login(FTP_USER, FTP_PASS)
            
            # Check if file exists
            file_list = []
            ftp.retrlines("LIST", file_list.append)
            
            ftp.quit()
            
            # Check if our file is in the list
            for line in file_list:
                if FTP_FILE_PATH in line:
                    return True
            
            return False
        except Exception as e:
            print(f"Error checking FTP file: {e}")
            raise
    
    def download_vendor_file(**context: Any) -> str:
        """
        Download the vendor inventory file from FTP.
        """
        try:
            ftp = FTP(FTP_HOST)
            ftp.login(FTP_USER, FTP_PASS)
            
            # Download file
            with open(LOCAL_FILE_PATH, "wb") as f:
                ftp.retrbinary(f"RETR {FTP_FILE_PATH}", f.write)
            
            ftp.quit()
            print(f"Successfully downloaded {FTP_FILE_PATH} to {LOCAL_FILE_PATH}")
            return LOCAL_FILE_PATH
        except Exception as e:
            print(f"Error downloading FTP file: {e}")
            raise
    
    def cleanse_vendor_data(**context: Any) -> pd.DataFrame:
        """
        Clean null values and standardize the vendor inventory data.
        """
        try:
            # Read the downloaded CSV file
            df = pd.read_csv(LOCAL_FILE_PATH)
            
            # Clean null values - fill with appropriate defaults
            for column in df.columns:
                if df[column].dtype == 'object':
                    df[column].fillna('UNKNOWN', inplace=True)
                else:
                    df[column].fillna(0, inplace=True)
            
            # Standardize string columns (convert to uppercase)
            string_columns = df.select_dtypes(include=['object']).columns
            df[string_columns] = df[string_columns].apply(lambda x: x.str.upper())
            
            # Save cleansed data for debugging
            cleansed_path = "/tmp/cleansed_vendor_inventory.csv"
            df.to_csv(cleansed_path, index=False)
            print(f"Cleansed data saved to {cleansed_path}")
            
            return df
        except Exception as e:
            print(f"Error cleansing vendor data: {e}")
            raise
    
    def merge_with_internal_inventory(**context: Any) -> None:
        """
        Merge the cleansed vendor inventory data with the internal inventory table.
        """
        try:
            # Get cleansed data from previous task
            cleansed_data = context["task_instance"].xcom_pull(
                task_ids="cleanse_vendor_data"
            )
            
            if cleansed_data is None:
                raise ValueError("No cleansed data received from previous task")
            
            # Convert to DataFrame if it's not already
            if not isinstance(cleansed_data, pd.DataFrame):
                df = pd.DataFrame(cleansed_data)
            else:
                df = cleansed_data
            
            # Connect to PostgreSQL
            postgres_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            
            # Create a temporary table for the vendor data
            temp_table = "temp_vendor_inventory"
            
            # Drop temp table if exists
            postgres_hook.run(f"DROP TABLE IF EXISTS {temp_table}")
            
            # Create temp table structure (assuming standard inventory columns)
            create_temp_table_sql = f"""
            CREATE TABLE {temp_table} (
                id SERIAL PRIMARY KEY,
                product_id VARCHAR(50),
                product_name VARCHAR(200),
                quantity INTEGER,
                price DECIMAL(10,2),
                vendor VARCHAR(100),
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
            postgres_hook.run(create_temp_table_sql)
            
            # Insert data into temp table
            for _, row in df.iterrows():
                insert_sql = f"""
                INSERT INTO {temp_table} (product_id, product_name, quantity, price, vendor)
                VALUES (%(product_id)s, %(product_name)s, %(quantity)s, %(price)s, %(vendor)s);
                """
                postgres_hook.run(insert_sql, parameters=row.to_dict())
            
            # Merge with internal inventory (upsert logic)
            merge_sql = f"""
            INSERT INTO internal_inventory (product_id, product_name, quantity, price, vendor, last_updated)
            SELECT product_id, product_name, quantity, price, vendor, last_updated
            FROM {temp_table}
            ON CONFLICT (product_id) 
            DO UPDATE SET 
                product_name = EXCLUDED.product_name,
                quantity = internal_inventory.quantity + EXCLUDED.quantity,
                price = EXCLUDED.price,
                vendor = EXCLUDED.vendor,
                last_updated = EXCLUDED.last_updated;
            """
            postgres_hook.run(merge_sql)
            
            # Clean up temp table
            postgres_hook.run(f"DROP TABLE {temp_table}")
            
            print("Successfully merged vendor data with internal inventory")
            
        except Exception as e:
            print(f"Error merging with internal inventory: {e}")
            raise
    
    # Task 1: Wait for FTP file
    wait_for_ftp_file_task = PythonOperator(
        task_id="wait_for_ftp_file",
        python_callable=wait_for_ftp_file,
        poke_interval=30,
        timeout=300,
    )
    
    # Task 2: Download vendor file
    download_vendor_file_task = PythonOperator(
        task_id="download_vendor_file",
        python_callable=download_vendor_file,
    )
    
    # Task 3: Cleanse vendor data
    cleanse_vendor_data_task = PythonOperator(
        task_id="cleanse_vendor_data",
        python_callable=cleanse_vendor_data,
    )
    
    # Task 4: Merge with internal inventory
    merge_with_internal_inventory_task = PythonOperator(
        task_id="merge_with_internal_inventory",
        python_callable=merge_with_internal_inventory,
    )
    
    # Set up dependencies
    wait_for_ftp_file_task >> download_vendor_file_task
    download_vendor_file_task >> cleanse_vendor_data_task
    cleanse_vendor_data_task >> merge_with_internal_inventory_task