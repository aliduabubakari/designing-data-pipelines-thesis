from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.utils.dates import days_ago
from datetime import timedelta
import ftplib
import pandas as pd
import sqlalchemy

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def download_vendor_file_func():
    ftp_host = 'ftp.example.com'  # Replace with actual FTP host
    ftp_user = 'user'  # Replace with actual FTP user
    ftp_pass = 'password'  # Replace with actual FTP password
    remote_file = 'vendor_inventory.csv'
    local_file = '/tmp/vendor_inventory.csv'
    
    with ftplib.FTP(ftp_host) as ftp:
        ftp.login(user=ftp_user, passwd=ftp_pass)
        with open(local_file, 'wb') as f:
            ftp.retrbinary(f'RETR {remote_file}', f.write)

def cleanse_vendor_data_func():
    input_file = '/tmp/vendor_inventory.csv'
    df = pd.read_csv(input_file)
    df_cleansed = df.dropna()
    # Additional cleansing logic can be added here
    return df_cleansed

def merge_with_internal_inventory_func(**context):
    cleansed_data = context['ti'].xcom_pull(task_ids='cleanse_vendor_data')
    # Database connection details - replace with actual values
    db_conn_str = 'postgresql://user:password@localhost:5432/mydatabase'
    engine = sqlalchemy.create_engine(db_conn_str)
    
    internal_inventory = pd.read_sql_table('internal_inventory', engine)
    # Merge logic - this is a simple example, adjust as needed
    merged_data = pd.concat([internal_inventory, cleansed_data], ignore_index=True)
    merged_data.to_sql('updated_internal_inventory', engine, if_exists='replace', index=False)

with DAG(
    'ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory',
    schedule_interval='@daily',
    catchup=False,
    tags=['inventory'],
) as dag:

    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        path='vendor_inventory.csv',
        ftp_conn_id='ftp_default',  # Set up FTP connection in Airflow
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file_func,
    )

    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data_func,
    )

    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory_func,
    )

    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory