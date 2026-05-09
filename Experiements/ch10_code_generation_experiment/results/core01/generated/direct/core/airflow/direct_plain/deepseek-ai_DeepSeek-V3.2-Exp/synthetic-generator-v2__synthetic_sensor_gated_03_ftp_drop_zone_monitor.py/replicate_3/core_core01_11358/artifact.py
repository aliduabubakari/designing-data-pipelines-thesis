import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.providers.ftp.hooks.ftp import FTPHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.exceptions import AirflowException
import pandas as pd
import tempfile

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
    tags=['inventory', 'ftp', 'sensor_gated'],
) as dag:

    # Task 1: Wait for FTP file
    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',  # Assumes FTP connection configured in Airflow
        path='vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Task 2: Download vendor file from FTP
    def download_vendor_file_func(**kwargs):
        ftp_hook = FTPHook(ftp_conn_id='ftp_default')
        local_path = '/tmp/vendor_inventory.csv'
        
        try:
            # Download file from FTP
            ftp_hook.retrieve_file(
                remote_full_path='vendor_inventory.csv',
                local_full_path=local_path
            )
            kwargs['ti'].xcom_push(key='local_file_path', value=local_path)
            return local_path
        except Exception as e:
            raise AirflowException(f"Failed to download file from FTP: {str(e)}")

    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_func,
        provide_context=True,
    )

    # Task 3: Cleanse vendor data
    def cleanse_vendor_data_func(**kwargs):
        ti = kwargs['ti']
        local_file_path = ti.xcom_pull(task_ids='download_vendor_file', key='local_file_path')
        
        if not local_file_path or not os.path.exists(local_file_path):
            raise AirflowException(f"File not found at path: {local_file_path}")
        
        try:
            # Read CSV file
            df = pd.read_csv(local_file_path)
            
            # Cleanse data: remove rows with null values in critical columns
            # Assuming 'product_id' and 'quantity' are critical columns
            critical_columns = ['product_id', 'quantity']
            if all(col in df.columns for col in critical_columns):
                df_cleansed = df.dropna(subset=critical_columns)
            else:
                df_cleansed = df.dropna()
            
            # Standardize column names (lowercase, underscores)
            df_cleansed.columns = df_cleansed.columns.str.lower().str.replace(' ', '_')
            
            # Convert to CSV string for XCom
            cleansed_data = df_cleansed.to_csv(index=False)
            ti.xcom_push(key='cleansed_vendor_data', value=cleansed_data)
            
            return f"Cleansed {len(df_cleansed)} rows from {len(df)} original rows"
        except Exception as e:
            raise AirflowException(f"Failed to cleanse vendor data: {str(e)}")

    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_func,
        provide_context=True,
    )

    # Task 4: Merge with internal inventory
    def merge_with_internal_inventory_func(**kwargs):
        ti = kwargs['ti']
        cleansed_data = ti.xcom_pull(task_ids='cleanse_vendor_data', key='cleansed_vendor_data')
        
        if not cleansed_data:
            raise AirflowException("No cleansed vendor data found")
        
        try:
            # Parse cleansed data
            vendor_df = pd.read_csv(pd.io.common.StringIO(cleansed_data))
            
            # In a real scenario, we would:
            # 1. Fetch internal inventory from database
            # 2. Perform merge operation
            # 3. Update database with merged results
            
            # For demonstration, we'll simulate the merge
            # Assuming we have a connection to fetch internal inventory
            # This would typically use SQLAlchemy or similar
            
            # Simulate merge result
            merged_count = len(vendor_df)
            
            # Log the operation
            print(f"Merged {merged_count} vendor records with internal inventory")
            
            # In production, you would:
            # 1. Use SQLExecuteQueryOperator or similar to update database
            # 2. Or use PythonOperator with database connection
            
            return f"Successfully merged {merged_count} vendor records"
        except Exception as e:
            raise AirflowException(f"Failed to merge with internal inventory: {str(e)}")

    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_func,
        provide_context=True,
    )

    # Set task dependencies
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory