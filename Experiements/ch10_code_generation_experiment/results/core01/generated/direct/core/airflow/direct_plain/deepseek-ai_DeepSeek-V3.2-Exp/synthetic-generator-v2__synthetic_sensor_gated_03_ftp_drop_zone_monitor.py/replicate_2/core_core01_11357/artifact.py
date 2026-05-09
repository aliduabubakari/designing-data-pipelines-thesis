import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.providers.ftp.hooks.ftp import FTPHook
import pandas as pd
from sqlalchemy import create_engine
import tempfile

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def download_vendor_file_func(**context):
    """
    Download vendor inventory file from FTP server.
    """
    ftp_hook = FTPHook(ftp_conn_id='ftp_default')
    local_path = '/tmp/vendor_inventory.csv'
    
    try:
        ftp_hook.retrieve_file(
            remote_full_path='vendor_inventory.csv',
            local_full_path=local_path
        )
        context['ti'].xcom_push(key='local_file_path', value=local_path)
        print(f"File downloaded successfully to {local_path}")
        return local_path
    except Exception as e:
        print(f"Error downloading file: {e}")
        raise

def cleanse_vendor_data_func(**context):
    """
    Cleanse vendor inventory data by removing null values and standardizing.
    """
    ti = context['ti']
    local_file_path = ti.xcom_pull(task_ids='download_vendor_file', key='local_file_path')
    
    if not local_file_path:
        local_file_path = '/tmp/vendor_inventory.csv'
    
    try:
        df = pd.read_csv(local_file_path)
        
        # Remove rows with all null values
        df_cleaned = df.dropna(how='all')
        
        # Fill missing values for numeric columns with 0
        numeric_cols = df_cleaned.select_dtypes(include=['number']).columns
        df_cleaned[numeric_cols] = df_cleaned[numeric_cols].fillna(0)
        
        # Fill missing values for string columns with 'Unknown'
        string_cols = df_cleaned.select_dtypes(include=['object']).columns
        df_cleaned[string_cols] = df_cleaned[string_cols].fillna('Unknown')
        
        # Standardize column names (lowercase, replace spaces with underscores)
        df_cleaned.columns = [col.strip().lower().replace(' ', '_') for col in df_cleaned.columns]
        
        # Save cleansed data to temporary file
        with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as tmp_file:
            df_cleaned.to_csv(tmp_file.name, index=False)
            cleansed_path = tmp_file.name
        
        context['ti'].xcom_push(key='cleansed_data_path', value=cleansed_path)
        print(f"Data cleansed successfully. Rows: {len(df_cleaned)}")
        return cleansed_path
    except Exception as e:
        print(f"Error cleansing data: {e}")
        raise

def merge_with_internal_inventory_func(**context):
    """
    Merge cleansed vendor data with internal inventory.
    """
    ti = context['ti']
    cleansed_data_path = ti.xcom_pull(task_ids='cleanse_vendor_data', key='cleansed_data_path')
    
    if not cleansed_data_path:
        raise ValueError("No cleansed data found")
    
    try:
        # Load cleansed vendor data
        vendor_df = pd.read_csv(cleansed_data_path)
        
        # Connect to database (assuming PostgreSQL for this example)
        engine = create_engine('postgresql://user:password@localhost:5432/inventory_db')
        
        # Load internal inventory data
        internal_df = pd.read_sql('SELECT * FROM internal_inventory', engine)
        
        # Merge strategy: outer join on common columns
        # Find common columns between vendor and internal data
        common_cols = list(set(vendor_df.columns) & set(internal_df.columns))
        
        if common_cols:
            # Perform merge on common columns
            merged_df = pd.merge(
                vendor_df,
                internal_df,
                on=common_cols,
                how='outer',
                suffixes=('_vendor', '_internal')
            )
        else:
            # If no common columns, concatenate
            merged_df = pd.concat([vendor_df, internal_df], ignore_index=True)
        
        # Save merged data back to database
        merged_df.to_sql('updated_internal_inventory', engine, if_exists='replace', index=False)
        
        print(f"Merged data saved successfully. Total rows: {len(merged_df)}")
        
        # Clean up temporary files
        if os.path.exists(cleansed_data_path):
            os.remove(cleansed_data_path)
        
        return "Merge completed successfully"
    except Exception as e:
        print(f"Error merging data: {e}")
        raise

with DAG(
    dag_id='ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['inventory', 'ftp', 'batch', 'sensor_gated'],
) as dag:
    
    # Step 1: Wait for FTP file
    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_default',
        path='vendor_inventory.csv',
        mode='reschedule',
        poke_interval=30,
        timeout=300,
    )
    
    # Step 2: Download vendor file
    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 3: Cleanse vendor data
    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 4: Merge with internal inventory
    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Define task dependencies
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory