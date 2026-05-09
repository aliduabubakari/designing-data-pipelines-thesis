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
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def download_vendor_file():
    ftp_host = 'ftp.example.com'
    ftp_user = 'user'
    ftp_passwd = 'password'
    remote_file = 'vendor_inventory.csv'
    local_file = '/tmp/vendor_inventory.csv'
    
    with ftplib.FTP(ftp_host) as ftp:
        ftp.login(user=ftp_user, passwd=ftp_passwd)
        with open(local_file, 'wb') as f:
            ftp.retrbinary(f'RETR {remote_file}', f.write)

def cleanse_vendor_data():
    input_file = '/tmp/vendor_inventory.csv'
    df = pd.read_csv(input_file)
    df_cleansed = df.dropna()
    return df_cleansed

def merge_with_internal_inventory(**kwargs):
    ti = kwargs['ti']
    cleansed_data = ti.xcom_pull(task_ids='cleanse_vendor_data')
    
    db_uri = 'postgresql://user:password@localhost:5432/inventory_db'
    engine = sqlalchemy.create_engine(db_uri)
    
    internal_inventory = pd.read_sql_table('internal_inventory', engine)
    merged_inventory = pd.concat([internal_inventory, cleansed_data], ignore_index=True)
    merged_inventory.to_sql('updated_internal_inventory', engine, if_exists='replace', index=False)

with DAG(
    'ftp_vendor_inventory_processor',
    default_args=default_args,
    description='Wait for vendor inventory file on FTP, download, cleanse, and merge with internal inventory',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['inventory'],
) as dag:

    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        path='vendor_inventory.csv',
        ftp_conn_id='ftp_default',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    download_vendor_file_task = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file,
    )

    cleanse_vendor_data_task = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data,
    )

    merge_with_internal_inventory_task = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory,
    )

    wait_for_ftp_file >> download_vendor_file_task >> cleanse_vendor_data_task >> merge_with_internal_inventory_task