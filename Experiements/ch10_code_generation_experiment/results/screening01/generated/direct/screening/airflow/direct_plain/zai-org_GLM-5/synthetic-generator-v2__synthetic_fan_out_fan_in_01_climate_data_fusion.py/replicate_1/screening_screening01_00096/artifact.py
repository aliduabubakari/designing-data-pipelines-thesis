"""
Climate Data Fusion Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion.py
Name: climate_data_fusion_pipeline
Purpose: Download weather-station data from five meteorological agencies, normalize each source
         independently, and merge the normalized outputs into one unified climate dataset.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import os
import urllib.request
import pandas as pd

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Data directory for storing downloaded and processed files
DATA_DIR = '/tmp/climate_data'


def ensure_data_dir():
    """Ensure the data directory exists."""
    os.makedirs(DATA_DIR, exist_ok=True)


def download_noaa(**context):
    """Download NOAA weather-station CSV data from FTP."""
    ensure_data_dir()
    output_path = os.path.join(DATA_DIR, 'noaa_data.csv')
    ftp_url = "ftp://noaa.gov/weather/stations.csv"
    urllib.request.urlretrieve(ftp_url, output_path)
    return output_path


def download_ecmwf(**context):
    """Download ECMWF weather-station CSV data from HTTP API."""
    ensure_data_dir()
    output_path = os.path.join(DATA_DIR, 'ecmwf_data.csv')
    api_url = "https://ecmwf.int/data/stations.csv"
    urllib.request.urlretrieve(api_url, output_path)
    return output_path


def download_jma(**context):
    """Download JMA weather-station CSV data from HTTP API."""
    ensure_data_dir()
    output_path = os.path.join(DATA_DIR, 'jma_data.csv')
    api_url = "https://jma.go.jp/weather/stations.csv"
    urllib.request.urlretrieve(api_url, output_path)
    return output_path


def download_metoffice(**context):
    """Download MetOffice weather-station CSV data from HTTP API."""
    ensure_data_dir()
    output_path = os.path.join(DATA_DIR, 'metoffice_data.csv')
    api_url = "https://metoffice.gov.uk/data/stations.csv"
    urllib.request.urlretrieve(api_url, output_path)
    return output_path


def download_bom(**context):
    """Download BOM weather-station CSV data from HTTP API."""
    ensure_data_dir()
    output_path = os.path.join(DATA_DIR, 'bom_data.csv')
    api_url = "https://bom.gov.au/observations/stations.csv"
    urllib.request.urlretrieve(api_url, output_path)
    return output_path


def normalize_noaa(**context):
    """Normalize NOAA data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'noaa_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_noaa_data.csv')
    df = pd.read_csv(input_path)
    df_normalized = df.copy()
    df_normalized['source'] = 'NOAA'
    df_normalized.to_csv(output_path, index=False)
    return output_path


def normalize_ecmwf(**context):
    """Normalize ECMWF data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'ecmwf_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_ecmwf_data.csv')
    df = pd.read_csv(input_path)
    df_normalized = df.copy()
    df_normalized['source'] = 'ECMWF'
    df_normalized.to_csv(output_path, index=False)
    return output_path


def normalize_jma(**context):
    """Normalize JMA data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'jma_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_jma_data.csv')
    df = pd.read_csv(input_path)
    df_normalized = df.copy()
    df_normalized['source'] = 'JMA'
    df_normalized.to_csv(output_path, index=False)
    return output_path


def normalize_metoffice(**context):
    """Normalize MetOffice data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'metoffice_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_metoffice_data.csv')
    df = pd.read_csv(input_path)
    df_normalized = df.copy()
    df_normalized['source'] = 'MetOffice'
    df_normalized.to_csv(output_path, index=False)
    return output_path


def normalize_bom(**context):
    """Normalize BOM data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'bom_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_bom_data.csv')
    df = pd.read_csv(input_path)
    df_normalized = df.copy()
    df_normalized['source'] = 'BOM'
    df_normalized.to_csv(output_path, index=False)
    return output_path


def merge_climate_data(**context):
    """Merge the normalized climate datasets into one unified output."""
    output_path = os.path.join(DATA_DIR, 'unified_climate_dataset.parquet')
    normalized_files = [
        os.path.join(DATA_DIR, 'normalized_noaa_data.csv'),
        os.path.join(DATA_DIR, 'normalized_ecmwf_data.csv'),
        os.path.join(DATA_DIR, 'normalized_jma_data.csv'),
        os.path.join(DATA_DIR, 'normalized_metoffice_data.csv'),
        os.path.join(DATA_DIR, 'normalized_bom_data.csv'),
    ]
    dfs = [pd.read_csv(f) for f in normalized_files]
    merged_df = pd.concat(dfs, ignore_index=True)
    merged_df.to_parquet(output_path, index=False)
    return output_path


with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download weather-station data from five meteorological agencies, '
                'normalize each source independently, and merge the normalized outputs '
                'into one unified climate dataset.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    # Download tasks (fan-out)
    download_noaa_task = PythonOperator(
        task_id='download_noaa',
        python_callable=download_noaa,
    )

    download_ecmwf_task = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_ecmwf,
    )

    download_jma_task = PythonOperator(
        task_id='download_jma',
        python_callable=download_jma,
    )

    download_metoffice_task = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_metoffice,
    )

    download_bom_task = PythonOperator(
        task_id='download_bom',
        python_callable=download_bom,
    )

    # Normalize tasks
    normalize_noaa_task = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_noaa,
    )

    normalize_ecmwf_task = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_ecmwf,
    )

    normalize_jma_task = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_jma,
    )

    normalize_metoffice_task = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_metoffice,
    )

    normalize_bom_task = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_bom,
    )

    # Merge task (fan-in)
    merge_climate_data_task = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data,
    )

    # Define dependencies: download -> normalize chains
    download_noaa_task >> normalize_noaa_task
    download_ecmwf_task >> normalize_ecmwf_task
    download_jma_task >> normalize_jma_task
    download_metoffice_task >> normalize_metoffice_task
    download_bom_task >> normalize_bom_task

    # All normalize tasks converge to merge (fan-in)
    [normalize_noaa_task, normalize_ecmwf_task, normalize_jma_task,
     normalize_metoffice_task, normalize_bom_task] >> merge_climate_data_task