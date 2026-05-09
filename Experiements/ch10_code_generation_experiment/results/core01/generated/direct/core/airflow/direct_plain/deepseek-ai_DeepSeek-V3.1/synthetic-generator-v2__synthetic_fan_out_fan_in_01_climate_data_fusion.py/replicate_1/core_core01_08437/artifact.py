from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.providers.http.sensors.http import HttpSensor
import requests
import pandas as pd
import ftplib
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

def download_noaa():
    ftp_host = "ftp.noaa.gov"
    ftp_path = "/weather/stations.csv"
    local_path = "noaa_data.csv"
    
    with ftplib.FTP(ftp_host) as ftp:
        ftp.login()
        with open(local_path, 'wb') as f:
            ftp.retrbinary(f"RETR {ftp_path}", f.write)

def download_ecmwf():
    url = "https://ecmwf.int/data/stations.csv"
    local_path = "ecmwf_data.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)

def download_jma():
    url = "https://jma.go.jp/weather/stations.csv"
    local_path = "jma_data.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)

def download_metoffice():
    url = "https://metoffice.gov.uk/data/stations.csv"
    local_path = "metoffice_data.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)

def download_bom():
    url = "https://bom.gov.au/observations/stations.csv"
    local_path = "bom_data.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)

def normalize_noaa():
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    df = pd.read_csv(input_path)
    # Add normalization logic here
    df.to_csv(output_path, index=False)

def normalize_ecmwf():
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    df = pd.read_csv(input_path)
    # Add normalization logic here
    df.to_csv(output_path, index=False)

def normalize_jma():
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    df = pd.read_csv(input_path)
    # Add normalization logic here
    df.to_csv(output_path, index=False)

def normalize_metoffice():
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    df = pd.read_csv(input_path)
    # Add normalization logic here
    df.to_csv(output_path, index=False)

def normalize_bom():
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    df = pd.read_csv(input_path)
    # Add normalization logic here
    df.to_csv(output_path, index=False)

def merge_climate_data():
    files = [
        "normalized_noaa_data.csv",
        "normalized_ecmwf_data.csv",
        "normalized_jma_data.csv",
        "normalized_metoffice_data.csv",
        "normalized_bom_data.csv"
    ]
    dfs = [pd.read_csv(f) for f in files]
    merged_df = pd.concat(dfs, ignore_index=True)
    merged_df.to_parquet("unified_climate_dataset.parquet", index=False)

with DAG(
    'climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download and merge climate data from multiple sources',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['climate', 'data_fusion'],
) as dag:

    download_noaa_task = PythonOperator(
        task_id='download_noaa',
        python_callable=download_noaa,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    download_ecmwf_task = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_ecmwf,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    download_jma_task = PythonOperator(
        task_id='download_jma',
        python_callable=download_jma,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    download_metoffice_task = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_metoffice,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    download_bom_task = PythonOperator(
        task_id='download_bom',
        python_callable=download_bom,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_noaa_task = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_noaa,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_ecmwf_task = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_ecmwf,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_jma_task = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_jma,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_metoffice_task = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_metoffice,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_bom_task = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_bom,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    merge_climate_data_task = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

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