from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.base import BaseSensorOperator
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from airflow.decorators import get_current_context
import pandas as pd
from io import StringIO
from sqlalchemy import create_engine
from ftplib import FTP

REMOTE_PATH = 'vendor_inventory.csv'
LOCAL_PATH = '/tmp/vendor_inventory.csv'
FTP_CONN_ID = 'ftp_default'
DB_CONN_ID = 'inventory_db'

class FTPSensor(BaseSensorOperator):
    template_fields = ('ftp_path',)
    
    def __init__(self, ftp_path, ftp_conn_id='ftp_default', **kwargs):
        super().__init__(**kwargs)
        self.ftp_path = ftp_path
        self.ftp_conn_id = ftp_conn_id

    def poke(self, context):
        conn = BaseHook.get_connection(self.ftp_conn_id)
        ftp = FTP(conn.host)
        ftp.login(conn.login, conn.password)
        try:
            size = ftp.size(self.ftp_path)
            return size is not None
        except Exception:
            return False
        finally:
            ftp.quit()

def download_vendor_file():
    conn = BaseHook.get_connection(FTP_CONN_ID)
    ftp = FTP(conn.host)
    ftp.login(conn.login, conn.password)
    with open(LOCAL_PATH, 'wb') as f:
        ftp.retrbinary(f'RETR {REMOTE_PATH}', f.write)
    ftp.quit()

def cleanse_vendor_data():
    df = pd.read_csv(LOCAL_PATH)
    df = df.dropna(how='all')
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    return df.to_csv(index=False)

def merge_with_internal_inventory():
    context = get_current_context()
    ti = context['ti']
    cleansed_csv = ti.xcom_pull(task_ids='cleanse_vendor_data')
    vendor_df = pd.read_csv(StringIO(cleansed_csv))
    
    conn = BaseHook.get_connection(DB_CONN_ID)
    engine = create_engine(conn.get_uri())
    
    internal_df = pd.read_sql_table('internal_inventory', engine)
    merged_df = pd.merge(internal_df, vendor_df, on='product_id', how='inner')
    merged_df.to_sql('internal_inventory', engine, if_exists='replace', index=False)

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'ftp_vendor_inventory_processor',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
) as dag:
    
    wait_for_ftp_file = FTPSensor(
        task_id='wait_for_ftp_file',
        ftp_path=REMOTE_PATH,
        ftp_conn_id=FTP_CONN_ID,
        poke_interval=30,
        timeout=300,
        retries=2,
        retry_delay=timedelta(minutes=5),
        mode='reschedule',
    )
    
    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory