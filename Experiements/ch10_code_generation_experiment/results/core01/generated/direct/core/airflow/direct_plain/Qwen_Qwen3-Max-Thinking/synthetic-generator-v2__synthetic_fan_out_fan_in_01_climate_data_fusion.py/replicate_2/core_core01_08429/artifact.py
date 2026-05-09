from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests
import pandas as pd
import os

# Define default arguments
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

# Helper functions for downloading and processing

def download_noaa(**context):
    url = 'ftp://noaa.gov/weather/stations.csv'
    output_path = '/tmp/noaa_data.csv'
    # Note: FTP download with requests is not supported; use urllib for FTP
    import urllib.request
    urllib.request.urlretrieve(url, output_path)
    return output_path

def download_ecmwf(**context):
    url = 'https://ecmwf.int/data/stations.csv'
    output_path = '/tmp/ecmwf_data.csv'
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'wb') as f:
        f.write(response.content)
    return output_path

def download_jma(**context):
    url = 'https://jma.go.jp/weather/stations.csv'
    output_path = '/tmp/jma_data.csv'
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'wb') as f:
        f.write(response.content)
    return output_path

def download_metoffice(**context):
    url = 'https://metoffice.gov.uk/data/stations.csv'
    output_path = '/tmp/metoffice_data.csv'
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'wb') as f:
        f.write(response.content)
    return output_path

def download_bom(**context):
    url = 'https://bom.gov.au/observations/stations.csv'
    output_path = '/tmp/bom_data.csv'
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'wb') as f:
        f.write(response.content)
    return output_path

def normalize_noaa(**context):
    input_path = '/tmp/noaa_data.csv'
    output_path = '/tmp/normalized_noaa_data.csv'
    df = pd.read_csv(input_path)
    # Placeholder normalization: ensure consistent columns
    df_normalized = df.rename(columns=str.lower).assign(source='noaa')
    df_normalized.to_csv(output_path, index=False)
    return output_path

def normalize_ecmwf(**context):
    input_path = '/tmp/ecmwf_data.csv'
    output_path = '/tmp/normalized_ecmwf_data.csv'
    df = pd.read_csv(input_path)
    df_normalized = df.rename(columns=str.lower).assign(source='ecmwf')
    df_normalized.to_csv(output_path, index=False)
    return output_path

def normalize_jma(**context):
    input_path = '/tmp/jma_data.csv'
    output_path = '/tmp/normalized_jma_data.csv'
    df = pd.read_csv(input_path)
    df_normalized = df.rename(columns=str.lower).assign(source='jma')
    df_normalized.to_csv(output_path, index=False)
    return output_path

def normalize_metoffice(**context):
    input_path = '/tmp/metoffice_data.csv'
    output_path = '/tmp/normalized_metoffice_data.csv'
    df = pd.read_csv(input_path)
    df_normalized = df.rename(columns=str.lower).assign(source='metoffice')
    df_normalized.to_csv(output_path, index=False)
    return output_path

def normalize_bom(**context):
    input_path = '/tmp/bom_data.csv'
    output_path = '/tmp/normalized_bom_data.csv'
    df = pd.read_csv(input_path)
    df_normalized = df.rename(columns=str.lower).assign(source='bom')
    df_normalized.to_csv(output_path, index=False)
    return output_path

def merge_climate_data(**context):
    input_files = [
        '/tmp/normalized_noaa_data.csv',
        '/tmp/normalized_ecmwf_data.csv',
        '/tmp/normalized_jma_data.csv',
        '/tmp/normalized_metoffice_data.csv',
        '/tmp/normalized_bom_data.csv',
    ]
    output_path = '/tmp/unified_climate_dataset.parquet'
    dfs = [pd.read_csv(f) for f in input_files]
    merged_df = pd.concat(dfs, ignore_index=True)
    merged_df.to_parquet(output_path, index=False)
    return output_path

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
    normalize_bom_task
] >> merge_climate_data_task