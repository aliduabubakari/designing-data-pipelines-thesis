from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.base import BaseSensorOperator
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
import ftplib
import os
import pandas as pd
from io import StringIO
from sqlalchemy import create_engine


class FTPFileSensor(BaseSensorOperator):
    """
    Custom sensor that checks for the existence of a file on an FTP server.
    """
    def __init__(self, *, ftp_conn_id, file_path, **kwargs):
        super().__init__(**kwargs)
        self.ftp_conn_id = ftp_conn_id
        self.file_path = file_path

    def poke(self, context):
        conn = BaseHook.get_connection(self.ftp_conn_id)
        ftp = ftplib.FTP(conn.host)
        try:
            ftp.login(conn.login, conn.password)
            dirname = os.path.dirname(self.file_path)
            if dirname:
                ftp.cwd(dirname)
            files = ftp.nlst()
            return os.path.basename(self.file_path) in files
        except ftplib.error_perm as e:
            self.log.error(f"FTP error: {e}")
            return False
        finally:
            ftp.quit()


def download_vendor_file(ftp_conn_id, remote_path, local_path, **context):
    """
    Download a file from FTP to local path.
    """
    conn = BaseHook.get_connection(ftp_conn_id)
    ftp = ftplib.FTP(conn.host)
    try:
        ftp.login(conn.login, conn.password)
        with open(local_path, 'wb') as f:
            ftp.retrbinary(f'RETR {remote_path}', f.write)
    finally:
        ftp.quit()


def cleanse_vendor_data(local_path, **context):
    """
    Read the vendor inventory CSV, clean it, and push the cleansed data to XCom.
    """
    df = pd.read_csv(local_path)
    # Drop rows where all values are null
    df.dropna(how='all', inplace=True)
    # Standardize column names: lower and replace non-alphanumeric with underscore
    df.columns = [col.lower().replace(' ', '_').replace('-', '_') for col in df.columns]
    # Convert to CSV string
    csv_string = df.to_csv(index=False)
    # Push to XCom
    context['ti'].xcom_push(key='cleansed_vendor_data', value=csv_string)


def merge_with_internal_inventory(cleansed_data_key, db_conn_id, table_name, **context):
    """
    Merge the cleansed vendor data with the internal inventory table.
    """
    ti = context['ti']
    csv_string = ti.xcom_pull(key=cleansed_data_key, task_ids='cleanse_vendor_data')
    vendor_df = pd.read_csv(StringIO(csv_string))

    # Get the database connection
    conn = BaseHook.get_connection(db_conn_id)
    engine = create_engine(
        f"postgresql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
    )

    # Read the internal inventory table
    internal_inventory_df = pd.read_sql_table(table_name, engine)

    # Set index to product_id (assuming that's the key)
    internal_inventory_df.set_index('product_id', inplace=True)
    vendor_df.set_index('product_id', inplace=True)

    # Update the internal inventory with the vendor data for matching product_id
    internal_inventory_df.update(vendor_df)

    # Append new rows from vendor_df that are not in internal_inventory_df
    new_rows = vendor_df[~vendor_df.index.isin(internal_inventory_df.index)]
    internal_inventory_df = internal_inventory_df.append(new_rows)

    # Write back to the table, replacing the entire table
    internal_inventory_df.to_sql(table_name, engine, if_exists='replace', index=True)


default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    'ftp_vendor_inventory_processor',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Wait for a vendor inventory file on FTP, download it, cleanse the vendor data, and merge it with internal inventory records.'
) as dag:

    wait_for_ftp_file = FTPFileSensor(
        task_id='wait_for_ftp_file',
        ftp_conn_id='ftp_vendor',
        file_path='vendor_inventory.csv',
        poke_interval=30,
        timeout=300,
    )

    download_vendor_file = PythonOperator(
        task_id='download_vendor_file',
        python_callable=download_vendor_file,
        op_kwargs={
            'ftp_conn_id': 'ftp_vendor',
            'remote_path': 'vendor_inventory.csv',
            'local_path': '/tmp/vendor_inventory.csv'
        },
    )

    cleanse_vendor_data = PythonOperator(
        task_id='cleanse_vendor_data',
        python_callable=cleanse_vendor_data,
        op_kwargs={
            'local_path': '/tmp/vendor_inventory.csv'
        },
    )

    merge_with_internal_inventory = PythonOperator(
        task_id='merge_with_internal_inventory',
        python_callable=merge_with_internal_inventory,
        op_kwargs={
            'cleansed_data_key': 'cleansed_vendor_data',
            'db_conn_id': 'internal_inventory_db',
            'table_name': 'internal_inventory'
        },
    )

    wait_for_ftp_file >> download_vendor_file >> cleanse_vendor_data >> merge_with_internal_inventory