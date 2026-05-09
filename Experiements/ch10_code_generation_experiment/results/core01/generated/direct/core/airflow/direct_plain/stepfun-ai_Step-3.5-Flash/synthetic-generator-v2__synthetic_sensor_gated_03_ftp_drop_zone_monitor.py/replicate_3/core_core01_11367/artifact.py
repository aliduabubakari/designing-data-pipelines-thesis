from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.ftp.sensors.ftp import FTPFileSensor
from airflow.operators.python import PythonOperator
import ftplib
import pandas as pd
from airflow.hooks.dbapi import DbApiHook
import os

# Default arguments for DAG and tasks
default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
with DAG(
    'ftp_vendor_inventory_processor',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    description='Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory'
) as dag:

    # Task 1: wait_for_ftp_file - Monitor FTP server for vendor_inventory.csv
    wait_for_ftp_file = FTPFileSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_server',
        path='/vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
    )

    # Task 2: download_vendor_file - Download vendor_inventory.csv from FTP to /tmp
    def download_vendor_file():
        """Download vendor_inventory.csv from FTP server to /tmp/vendor_inventory.csv"""
        ftp_hook = ftplib.FTP()
        # Get FTP connection details from Airflow connection 'ftp_server'
        from airflow.hooks.ftp_hook import FTPHook
        ftp_hook_obj = FTPHook(ftp_conn_id='ftp_server')
        conn = ftp_hook_obj.get_conn()
        
        local_path = '/tmp/vendor_inventory.csv'
        remote_path = '/vendor_inventory.csv'
        
        with open(local_path, 'wb') as f:
            conn.retrbinary(f'RETR {remote_path}', f.write)
        
        conn.quit()
        return local_path

    download_vendor_file_op = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file,
    )

    # Task 3: cleanse_vendor_data - Clean null values and standardize vendor data
    def cleanse_vendor_data():
        """Read /tmp/vendor_inventory.csv, cleanse data, write to /tmp/cleansed_vendor_data.csv"""
        input_path = '/tmp/vendor_inventory.csv'
        output_path = '/tmp/cleansed_vendor_data.csv'
        
        # Read CSV
        df = pd.read_csv(input_path)
        
        # Clean null values: fill numeric with 0, strings with empty string
        for col in df.columns:
            if pd.api.types.is_numeric_dtype(df[col]):
                df[col] = df[col].fillna(0)
            else:
                df[col] = df[col].fillna('')
        
        # Standardize: strip whitespace from string columns
        for col in df.select_dtypes(include=['object']).columns:
            df[col] = df[col].astype(str).str.strip()
        
        # Drop rows with null product_id (assuming product_id is key)
        if 'product_id' in df.columns:
            df = df.dropna(subset=['product_id'])
        
        # Write cleansed data
        df.to_csv(output_path, index=False)
        return output_path

    cleanse_vendor_data_op = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data,
    )

    # Task 4: merge_with_internal_inventory - Merge cleansed vendor data with internal inventory table
    def merge_with_internal_inventory():
        """Read cleansed vendor data and internal inventory table, merge, update database"""
        vendor_path = '/tmp/cleansed_vendor_data.csv'
        vendor_df = pd.read_csv(vendor_path)
        
        # Set product_id as index for merging
        if 'product_id' in vendor_df.columns:
            vendor_df.set_index('product_id', inplace=True)
        else:
            raise ValueError("Vendor data must contain 'product_id' column")
        
        # Get database connection
        db_hook = DbApiHook(conn_id='internal_inventory_db')
        engine = db_hook.get_conn()
        
        # Read internal inventory table
        internal_df = pd.read_sql_table('internal_inventory', engine)
        
        # Set product_id as index
        if 'product_id' in internal_df.columns:
            internal_df.set_index('product_id', inplace=True)
        else:
            raise ValueError("Internal inventory table must contain 'product_id' column")
        
        # Merge: update existing rows and add new products
        internal_df.update(vendor_df)
        new_products = vendor_df[~vendor_df.index.isin(internal_df.index)]
        internal_df = pd.concat([internal_df, new_products])
        
        # Write back to database (replace entire table)
        internal_df.reset_index(inplace=True)
        internal_df.to_sql('internal_inventory', engine, if_exists='replace', index=False)
        
        # Close connection
        engine.dispose()

    merge_with_internal_inventory_op = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory,
    )

    # Define task dependencies
    wait_for_ftp_file >> download_vendor_file_op >> cleanse_vendor_data_op >> merge_with_internal_inventory_op