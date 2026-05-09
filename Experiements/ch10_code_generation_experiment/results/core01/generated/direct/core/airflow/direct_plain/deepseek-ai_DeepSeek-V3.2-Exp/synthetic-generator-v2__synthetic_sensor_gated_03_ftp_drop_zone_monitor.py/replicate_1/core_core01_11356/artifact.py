import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.providers.ftp.hooks.ftp import FTPHook
import pandas as pd
import tempfile
from sqlalchemy import create_engine
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory',
    schedule_interval='@daily',
    catchup=False,
    tags=['inventory', 'ftp', 'batch'],
) as dag:

    # Task 1: Wait for FTP file
    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',
        path='vendor_inventory.csv',
        mode='reschedule',
        poke_interval=30,
        timeout=300,
    )

    # Task 2: Download vendor file
    def download_vendor_file_func(**kwargs):
        ftp_hook = FTPHook(ftp_conn_id='ftp_default')
        local_path = '/tmp/vendor_inventory.csv'
        
        try:
            ftp_hook.retrieve_file(
                remote_full_path='vendor_inventory.csv',
                local_full_path=local_path
            )
            logging.info(f"Successfully downloaded file to {local_path}")
            return local_path
        except Exception as e:
            logging.error(f"Failed to download file: {e}")
            raise

    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_func,
        provide_context=True,
    )

    # Task 3: Cleanse vendor data
    def cleanse_vendor_data_func(**kwargs):
        ti = kwargs['ti']
        local_path = ti.xcom_pull(task_ids='download_vendor_file')
        
        if not local_path or not os.path.exists(local_path):
            raise FileNotFoundError(f"File not found: {local_path}")
        
        try:
            # Read CSV file
            df = pd.read_csv(local_path)
            
            # Cleanse data: remove rows with null values in key columns
            # Assuming 'product_id' and 'quantity' are required columns
            required_columns = ['product_id', 'quantity']
            for col in required_columns:
                if col in df.columns:
                    df = df.dropna(subset=[col])
            
            # Standardize column names (convert to lowercase, replace spaces)
            df.columns = df.columns.str.lower().str.replace(' ', '_')
            
            # Additional cleansing logic can be added here
            logging.info(f"Cleansed data shape: {df.shape}")
            
            # Save cleansed data to temporary file
            with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as tmp:
                df.to_csv(tmp.name, index=False)
                cleansed_path = tmp.name
            
            return cleansed_path
        except Exception as e:
            logging.error(f"Failed to cleanse data: {e}")
            raise

    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_func,
        provide_context=True,
    )

    # Task 4: Merge with internal inventory
    def merge_with_internal_inventory_func(**kwargs):
        ti = kwargs['ti']
        cleansed_path = ti.xcom_pull(task_ids='cleanse_vendor_data')
        
        if not cleansed_path or not os.path.exists(cleansed_path):
            raise FileNotFoundError(f"Cleansed file not found: {cleansed_path}")
        
        try:
            # Read cleansed data
            vendor_df = pd.read_csv(cleansed_path)
            
            # Connect to database (using SQLAlchemy)
            # Connection details should be configured in Airflow connections
            engine = create_engine('postgresql://user:password@host:port/database')
            
            # Read internal inventory table
            internal_df = pd.read_sql_table('internal_inventory', engine)
            
            # Merge strategy: update existing records and add new ones
            # Assuming 'product_id' is the key for merging
            if 'product_id' in vendor_df.columns and 'product_id' in internal_df.columns:
                # Update existing records
                merged_df = pd.merge(
                    internal_df,
                    vendor_df,
                    on='product_id',
                    how='outer',
                    suffixes=('_internal', '_vendor')
                )
                
                # For simplicity, prioritize vendor data for overlapping columns
                # This is a basic merge strategy - adjust based on business rules
                for col in vendor_df.columns:
                    if col != 'product_id' and f"{col}_vendor" in merged_df.columns:
                        merged_df[col] = merged_df[f"{col}_vendor"].combine_first(merged_df[f"{col}_internal"])
                        merged_df = merged_df.drop(columns=[f"{col}_vendor", f"{col}_internal"])
                
                # Save updated inventory back to database
                merged_df.to_sql('updated_internal_inventory', engine, if_exists='replace', index=False)
                logging.info(f"Merged inventory shape: {merged_df.shape}")
            else:
                logging.warning("'product_id' column not found in one or both dataframes")
                raise ValueError("Missing required column 'product_id'")
            
            # Clean up temporary file
            if os.path.exists(cleansed_path):
                os.remove(cleansed_path)
                
        except Exception as e:
            logging.error(f"Failed to merge inventory: {e}")
            raise

    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_func,
        provide_context=True,
    )

    # Set task dependencies
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory