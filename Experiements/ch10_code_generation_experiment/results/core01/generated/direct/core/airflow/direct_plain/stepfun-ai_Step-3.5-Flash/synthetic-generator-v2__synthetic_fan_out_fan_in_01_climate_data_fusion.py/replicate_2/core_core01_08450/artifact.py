from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import ftplib
import requests
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def download_noaa(**context):
    """Download NOAA weather-station CSV data via FTP."""
    ftp = ftplib.FTP('noaa.gov')
    ftp.login()
    with open('noaa_data.csv', 'wb') as f:
        ftp.retrbinary('RETR /weather/stations.csv', f.write)
    ftp.quit()


def download_ecmwf(**context):
    """Download ECMWF weather-station CSV data via HTTP API."""
    response = requests.get('https://ecmwf.int/data/stations.csv')
    response.raise_for_status()
    with open('ecmwf_data.csv', 'wb') as f:
        f.write(response.content)


def download_jma(**context):
    """Download JMA weather-station CSV data via HTTP API."""
    response = requests.get('https://jma.go.jp/weather/stations.csv')
    response.raise_for_status()
    with open('jma_data.csv', 'wb') as f:
        f.write(response.content)


def download_metoffice(**context):
    """Download MetOffice weather-station CSV data via HTTP API."""
    response = requests.get('https://metoffice.gov.uk/data/stations.csv')
    response.raise_for_status()
    with open('metoffice_data.csv', 'wb') as f:
        f.write(response.content)


def download_bom(**context):
    """Download BOM weather-station CSV data via HTTP API."""
    response = requests.get('https://bom.gov.au/observations/stations.csv')
    response.raise_for_status()
    with open('bom_data.csv', 'wb') as f:
        f.write(response.content)


def normalize_noaa(**context):
    """Normalize NOAA data into shared target format (minimal: copy)."""
    df = pd.read_csv('noaa_data.csv')
    df.to_csv('normalized_noaa_data.csv', index=False)


def normalize_ecmwf(**context):
    """Normalize ECMWF data into shared target format (minimal: copy)."""
    df = pd.read_csv('ecmwf_data.csv')
    df.to_csv('normalized_ecmwf_data.csv', index=False)


def normalize_jma(**context):
    """Normalize JMA data into shared target format (minimal: copy)."""
    df = pd.read_csv('jma_data.csv')
    df.to_csv('normalized_jma_data.csv', index=False)


def normalize_metoffice(**context):
    """Normalize MetOffice data into shared target format (minimal: copy)."""
    df = pd.read_csv('metoffice_data.csv')
    df.to_csv('normalized_metoffice_data.csv', index=False)


def normalize_bom(**context):
    """Normalize BOM data into shared target format (minimal: copy)."""
    df = pd.read_csv('bom_data.csv')
    df.to_csv('normalized_bom_data.csv', index=False)


def merge_climate_data(**context):
    """Merge normalized climate datasets into unified Parquet output."""
    files = [
        'normalized_noaa_data.csv',
        'normalized_ecmwf_data.csv',
        'normalized_jma_data.csv',
        'normalized_metoffice_data.csv',
        'normalized_bom_data.csv'
    ]
    dfs = [pd.read_csv(f) for f in files]
    merged_df = pd.concat(dfs, ignore_index=True)
    table = pa.Table.from_pandas(merged_df)
    pq.write_table(table, 'unified_climate_dataset.parquet')


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'climate_data_fusion_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Download and merge weather station data from five meteorological agencies.',
    tags=['climate', 'data-fusion'],
) as dag:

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

    # Set dependencies: each download triggers its normalization; all normalizations trigger merge.
    download_noaa_task >> normalize_noaa_task
    download_ecmwf_task >> normalize_ecmwf_task
    download_jma_task >> normalize_jma_task
    download_metoffice_task >> normalize_metoffice_task
    download_bom_task >> normalize_bom_task

    normalize_noaa_task >> merge_climate_data_task
    normalize_ecmwf_task >> merge_climate_data_task
    normalize_jma_task >> merge_climate_data_task
    normalize_metoffice_task >> merge_climate_data_task
    normalize_bom_task >> merge_climate_data_task