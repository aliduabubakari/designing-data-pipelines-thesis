from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests
import pandas as pd
import os

# Define default arguments
default_args = {
    'owner': 'climate_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG
with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download weather-station data from five meteorological agencies, normalize each source independently, and merge into one unified climate dataset.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['climate', 'data_fusion'],
) as dag:

    def download_noaa(**context):
        url = 'ftp://noaa.gov/weather/stations.csv'
        # Note: FTP download with requests is not supported; using urllib instead
        import urllib.request
        urllib.request.urlretrieve(url, 'noaa_data.csv')

    def download_ecmwf(**context):
        url = 'https://ecmwf.int/data/stations.csv'
        response = requests.get(url)
        response.raise_for_status()
        with open('ecmwf_data.csv', 'wb') as f:
            f.write(response.content)

    def download_jma(**context):
        url = 'https://jma.go.jp/weather/stations.csv'
        response = requests.get(url)
        response.raise_for_status()
        with open('jma_data.csv', 'wb') as f:
            f.write(response.content)

    def download_metoffice(**context):
        url = 'https://metoffice.gov.uk/data/stations.csv'
        response = requests.get(url)
        response.raise_for_status()
        with open('metoffice_data.csv', 'wb') as f:
            f.write(response.content)

    def download_bom(**context):
        url = 'https://bom.gov.au/observations/stations.csv'
        response = requests.get(url)
        response.raise_for_status()
        with open('bom_data.csv', 'wb') as f:
            f.write(response.content)

    def normalize_noaa(**context):
        df = pd.read_csv('noaa_data.csv')
        # Placeholder normalization logic
        normalized_df = df  # In real use, apply actual normalization
        normalized_df.to_csv('normalized_noaa_data.csv', index=False)

    def normalize_ecmwf(**context):
        df = pd.read_csv('ecmwf_data.csv')
        normalized_df = df
        normalized_df.to_csv('normalized_ecmwf_data.csv', index=False)

    def normalize_jma(**context):
        df = pd.read_csv('jma_data.csv')
        normalized_df = df
        normalized_df.to_csv('normalized_jma_data.csv', index=False)

    def normalize_metoffice(**context):
        df = pd.read_csv('metoffice_data.csv')
        normalized_df = df
        normalized_df.to_csv('normalized_metoffice_data.csv', index=False)

    def normalize_bom(**context):
        df = pd.read_csv('bom_data.csv')
        normalized_df = df
        normalized_df.to_csv('normalized_bom_data.csv', index=False)

    def merge_climate_data(**context):
        files = [
            'normalized_noaa_data.csv',
            'normalized_ecmwf_data.csv',
            'normalized_jma_data.csv',
            'normalized_metoffice_data.csv',
            'normalized_bom_data.csv'
        ]
        dfs = [pd.read_csv(f) for f in files]
        merged_df = pd.concat(dfs, ignore_index=True)
        merged_df.to_parquet('unified_climate_dataset.parquet', index=False)

    # Define tasks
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

    merge_climate_data_task = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data,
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