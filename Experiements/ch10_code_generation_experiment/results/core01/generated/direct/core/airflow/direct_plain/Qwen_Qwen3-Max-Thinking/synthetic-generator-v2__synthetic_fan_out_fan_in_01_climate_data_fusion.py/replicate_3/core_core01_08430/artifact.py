from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests
import ftplib
import pandas as pd
import os

# Define default_args
default_args = {
    'owner': 'climate-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG
dag = DAG(
    'climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download weather-station data from five meteorological agencies, normalize each source independently, and merge into one unified climate dataset.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['climate', 'data-fusion'],
)


# Helper functions
def download_noaa():
    """Download NOAA weather-station CSV data from FTP."""
    url = 'ftp://noaa.gov/weather/stations.csv'
    local_path = '/tmp/noaa_data.csv'
    try:
        with ftplib.FTP('noaa.gov') as ftp:
            ftp.login()
            with open(local_path, 'wb') as f:
                ftp.retrbinary('RETR /weather/stations.csv', f.write)
    except Exception as e:
        raise RuntimeError(f"Failed to download NOAA data: {e}")


def download_ecmwf():
    """Download ECMWF weather-station CSV data from HTTP API."""
    url = 'https://ecmwf.int/data/stations.csv'
    local_path = '/tmp/ecmwf_data.csv'
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)


def download_jma():
    """Download JMA weather-station CSV data from HTTP API."""
    url = 'https://jma.go.jp/weather/stations.csv'
    local_path = '/tmp/jma_data.csv'
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)


def download_metoffice():
    """Download MetOffice weather-station CSV data from HTTP API."""
    url = 'https://metoffice.gov.uk/data/stations.csv'
    local_path = '/tmp/metoffice_data.csv'
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)


def download_bom():
    """Download BOM weather-station CSV data from HTTP API."""
    url = 'https://bom.gov.au/observations/stations.csv'
    local_path = '/tmp/bom_data.csv'
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)


def normalize_noaa():
    """Normalize NOAA data into the shared target format."""
    input_path = '/tmp/noaa_data.csv'
    output_path = '/tmp/normalized_noaa_data.csv'
    df = pd.read_csv(input_path)
    # Placeholder normalization logic
    normalized_df = df.rename(columns=str.lower).assign(source='NOAA')
    normalized_df.to_csv(output_path, index=False)


def normalize_ecmwf():
    """Normalize ECMWF data into the shared target format."""
    input_path = '/tmp/ecmwf_data.csv'
    output_path = '/tmp/normalized_ecmwf_data.csv'
    df = pd.read_csv(input_path)
    normalized_df = df.rename(columns=str.lower).assign(source='ECMWF')
    normalized_df.to_csv(output_path, index=False)


def normalize_jma():
    """Normalize JMA data into the shared target format."""
    input_path = '/tmp/jma_data.csv'
    output_path = '/tmp/normalized_jma_data.csv'
    df = pd.read_csv(input_path)
    normalized_df = df.rename(columns=str.lower).assign(source='JMA')
    normalized_df.to_csv(output_path, index=False)


def normalize_metoffice():
    """Normalize MetOffice data into the shared target format."""
    input_path = '/tmp/metoffice_data.csv'
    output_path = '/tmp/normalized_metoffice_data.csv'
    df = pd.read_csv(input_path)
    normalized_df = df.rename(columns=str.lower).assign(source='MetOffice')
    normalized_df.to_csv(output_path, index=False)


def normalize_bom():
    """Normalize BOM data into the shared target format."""
    input_path = '/tmp/bom_data.csv'
    output_path = '/tmp/normalized_bom_data.csv'
    df = pd.read_csv(input_path)
    normalized_df = df.rename(columns=str.lower).assign(source='BOM')
    normalized_df.to_csv(output_path, index=False)


def merge_climate_data():
    """Merge the normalized climate datasets into one unified output."""
    files = [
        '/tmp/normalized_noaa_data.csv',
        '/tmp/normalized_ecmwf_data.csv',
        '/tmp/normalized_jma_data.csv',
        '/tmp/normalized_metoffice_data.csv',
        '/tmp/normalized_bom_data.csv',
    ]
    dfs = [pd.read_csv(f) for f in files]
    merged_df = pd.concat(dfs, ignore_index=True)
    output_path = '/tmp/unified_climate_dataset.parquet'
    merged_df.to_parquet(output_path, index=False)


# Define tasks
download_noaa_task = PythonOperator(
    task_id='download_noaa',
    python_callable=download_noaa,
    dag=dag,
)

download_ecmwf_task = PythonOperator(
    task_id='download_ecmwf',
    python_callable=download_ecmwf,
    dag=dag,
)

download_jma_task = PythonOperator(
    task_id='download_jma',
    python_callable=download_jma,
    dag=dag,
)

download_metoffice_task = PythonOperator(
    task_id='download_metoffice',
    python_callable=download_metoffice,
    dag=dag,
)

download_bom_task = PythonOperator(
    task_id='download_bom',
    python_callable=download_bom,
    dag=dag,
)

normalize_noaa_task = PythonOperator(
    task_id='normalize_noaa',
    python_callable=normalize_noaa,
    dag=dag,
)

normalize_ecmwf_task = PythonOperator(
    task_id='normalize_ecmwf',
    python_callable=normalize_ecmwf,
    dag=dag,
)

normalize_jma_task = PythonOperator(
    task_id='normalize_jma',
    python_callable=normalize_jma,
    dag=dag,
)

normalize_metoffice_task = PythonOperator(
    task_id='normalize_metoffice',
    python_callable=normalize_metoffice,
    dag=dag,
)

normalize_bom_task = PythonOperator(
    task_id='normalize_bom',
    python_callable=normalize_bom,
    dag=dag,
)

merge_climate_data_task = PythonOperator(
    task_id='merge_climate_data',
    python_callable=merge_climate_data,
    dag=dag,
)

# Set dependencies
download_noaa_task >> normalize_noaa_task
download_ecmwf_task >> normalize_ecmwf_task
download_jma_task >> normalize_jma_task
download_metoffice_task >> normalize_metoffice_task
download_bom_task >> normalize_bom_task

[
    normalize_noaa_task,
    normalize_ecmwf_task,
    normalize_jma_task,
    normalize_metoffice_task,
    normalize_bom_task,
] >> merge_climate_data_task