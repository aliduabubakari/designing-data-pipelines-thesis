import json
import os
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import PythonOperator
from airflow.providers.ftp.sensors.ftp import FTPSensor
from airflow.sensors.filesystem import FileSensor

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


def download_noaa_data():
    import ftplib

    # Placeholder for NOAA FTP download logic
    # This would need proper FTP connection details and error handling
    ftp_host = "ftp.noaa.gov"
    ftp_path = "/weather/stations.csv"
    local_path = "noaa_data.csv"

    try:
        ftp = ftplib.FTP(ftp_host)
        ftp.login()  # Anonymous login
        with open(local_path, "wb") as f:
            ftp.retrbinary(f"RETR {ftp_path}", f.write)
        ftp.quit()
    except Exception as e:
        raise Exception(f"Failed to download NOAA data: {e}")


def download_ecmwf_data():
    url = "https://ecmwf.int/data/stations.csv"
    local_path = "ecmwf_data.csv"

    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(local_path, "wb") as f:
            f.write(response.content)
    except Exception as e:
        raise Exception(f"Failed to download ECMWF data: {e}")


def download_jma_data():
    url = "https://jma.go.jp/weather/stations.csv"
    local_path = "jma_data.csv"

    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(local_path, "wb") as f:
            f.write(response.content)
    except Exception as e:
        raise Exception(f"Failed to download JMA data: {e}")


def download_metoffice_data():
    url = "https://metoffice.gov.uk/data/stations.csv"
    local_path = "metoffice_data.csv"

    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(local_path, "wb") as f:
            f.write(response.content)
    except Exception as e:
        raise Exception(f"Failed to download MetOffice data: {e}")


def download_bom_data():
    url = "https://bom.gov.au/observations/stations.csv"
    local_path = "bom_data.csv"

    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(local_path, "wb") as f:
            f.write(response.content)
    except Exception as e:
        raise Exception(f"Failed to download BOM data: {e}")


def normalize_noaa_data():
    # Placeholder normalization logic
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"

    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file {input_path} not found")

    # Read, process, and write normalized data
    df = pd.read_csv(input_path)
    # Add normalization transformations here
    df.to_csv(output_path, index=False)


def normalize_ecmwf_data():
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"

    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file {input_path} not found")

    df = pd.read_csv(input_path)
    # Add normalization transformations here
    df.to_csv(output_path, index=False)


def normalize_jma_data():
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"

    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file {input_path} not found")

    df = pd.read_csv(input_path)
    # Add normalization transformations here
    df.to_csv(output_path, index=False)


def normalize_metoffice_data():
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"

    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file {input_path} not found")

    df = pd.read_csv(input_path)
    # Add normalization transformations here
    df.to_csv(output_path, index=False)


def normalize_bom_data():
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"

    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file {input_path} not found")

    df = pd.read_csv(input_path)
    # Add normalization transformations here
    df.to_csv(output_path, index=False)


def merge_climate_data():
    # List of normalized files to merge
    files = [
        "normalized_noaa_data.csv",
        "normalized_ecmwf_data.csv",
        "normalized_jma_data.csv",
        "normalized_metoffice_data.csv",
        "normalized_bom_data.csv",
    ]

    # Check all files exist
    for file in files:
        if not os.path.exists(file):
            raise FileNotFoundError(f"File {file} not found")

    # Read and concatenate all dataframes
    dfs = [pd.read_csv(file) for file in files]
    merged_df = pd.concat(dfs, ignore_index=True)

    # Write to parquet
    output_path = "unified_climate_dataset.parquet"
    merged_df.to_parquet(output_path, index=False)


with DAG(
    dag_id="climate_data_fusion_pipeline",
    default_args=default_args,
    description="Download and merge climate data from multiple sources",
    schedule_interval="@daily",
    catchup=False,
    tags=["climate", "data_fusion"],
) as dag:

    download_noaa = PythonOperator(
        task_id="download_noaa",
        python_callable=download_noaa_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    download_ecmwf = PythonOperator(
        task_id="download_ecmwf",
        python_callable=download_ecmwf_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    download_jma = PythonOperator(
        task_id="download_jma",
        python_callable=download_jma_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    download_metoffice = PythonOperator(
        task_id="download_metoffice",
        python_callable=download_metoffice_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    download_bom = PythonOperator(
        task_id="download_bom",
        python_callable=download_bom_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_noaa = PythonOperator(
        task_id="normalize_noaa",
        python_callable=normalize_noaa_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_ecmwf = PythonOperator(
        task_id="normalize_ecmwf",
        python_callable=normalize_ecmwf_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_jma = PythonOperator(
        task_id="normalize_jma",
        python_callable=normalize_jma_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_metoffice = PythonOperator(
        task_id="normalize_metoffice",
        python_callable=normalize_metoffice_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    normalize_bom = PythonOperator(
        task_id="normalize_bom",
        python_callable=normalize_bom_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    merge_climate_data = PythonOperator(
        task_id="merge_climate_data",
        python_callable=merge_climate_data,
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    # Set up dependencies
    download_noaa >> normalize_noaa
    download_ecmwf >> normalize_ecmwf
    download_jma >> normalize_jma
    download_metoffice >> normalize_metoffice
    download_bom >> normalize_bom

    normalize_noaa >> merge_climate_data
    normalize_ecmwf >> merge_climate_data
    normalize_jma >> merge_climate_data
    normalize_metoffice >> merge_climate_data
    normalize_bom >> merge_climate_data