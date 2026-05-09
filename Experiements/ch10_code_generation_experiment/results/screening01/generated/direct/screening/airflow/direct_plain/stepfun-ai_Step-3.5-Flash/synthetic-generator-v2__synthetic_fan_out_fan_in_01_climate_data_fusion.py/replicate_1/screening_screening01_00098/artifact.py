from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import shutil
import pandas as pd
from ftplib import FTP
import requests

BASE_DIR = "/tmp/climate_data"

def get_run_dir(execution_date):
    return os.path.join(BASE_DIR, execution_date.strftime("%Y%m%d"))

def download_noaa(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    os.makedirs(run_dir, exist_ok=True)
    output_file = os.path.join(run_dir, "noaa_data.csv")
    with FTP('noaa.gov') as ftp:
        ftp.login()
        with open(output_file, 'wb') as f:
            ftp.retrbinary('RETR /weather/stations.csv', f.write)

def download_ecmwf(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    os.makedirs(run_dir, exist_ok=True)
    output_file = os.path.join(run_dir, "ecmwf_data.csv")
    url = "https://ecmwf.int/data/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_file, 'wb') as f:
        f.write(response.content)

def download_jma(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    os.makedirs(run_dir, exist_ok=True)
    output_file = os.path.join(run_dir, "jma_data.csv")
    url = "https://jma.go.jp/weather/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_file, 'wb') as f:
        f.write(response.content)

def download_metoffice(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    os.makedirs(run_dir, exist_ok=True)
    output_file = os.path.join(run_dir, "metoffice_data.csv")
    url = "https://metoffice.gov.uk/data/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_file, 'wb') as f:
        f.write(response.content)

def download_bom(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    os.makedirs(run_dir, exist_ok=True)
    output_file = os.path.join(run_dir, "bom_data.csv")
    url = "https://bom.gov.au/observations/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_file, 'wb') as f:
        f.write(response.content)

def normalize_noaa(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    input_file = os.path.join(run_dir, "noaa_data.csv")
    output_file = os.path.join(run_dir, "normalized_noaa_data.csv")
    df = pd.read_csv(input_file)
    df.to_csv(output_file, index=False)

def normalize_ecmwf(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    input_file = os.path.join(run_dir, "ecmwf_data.csv")
    output_file = os.path.join(run_dir, "normalized_ecmwf_data.csv")
    df = pd.read_csv(input_file)
    df.to_csv(output_file, index=False)

def normalize_jma(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    input_file = os.path.join(run_dir, "jma_data.csv")
    output_file = os.path.join(run_dir, "normalized_jma_data.csv")
    df = pd.read_csv(input_file)
    df.to_csv(output_file, index=False)

def normalize_metoffice(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    input_file = os.path.join(run_dir, "metoffice_data.csv")
    output_file = os.path.join(run_dir, "normalized_metoffice_data.csv")
    df = pd.read_csv(input_file)
    df.to_csv(output_file, index=False)

def normalize_bom(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    input_file = os.path.join(run_dir, "bom_data.csv")
    output_file = os.path.join(run_dir, "normalized_bom_data.csv")
    df = pd.read_csv(input_file)
    df.to_csv(output_file, index=False)

def merge_climate_data(**context):
    execution_date = context['execution_date']
    run_dir = get_run_dir(execution_date)
    normalized_files = [
        os.path.join(run_dir, "normalized_noaa_data.csv"),
        os.path.join(run_dir, "normalized_ecmwf_data.csv"),
        os.path.join(run_dir, "normalized_jma_data.csv"),
        os.path.join(run_dir, "normalized_metoffice_data.csv"),
        os.path.join(run_dir, "normalized_bom_data.csv")
    ]
    output_file = os.path.join(run_dir, "unified_climate_dataset.parquet")
    df_list = []
    for file in normalized_files:
        df = pd.read_csv(file)
        df_list.append(df)
    merged_df = pd.concat(df_list, ignore_index=True)
    merged_df.to_parquet(output_file, index=False)

default_args = {
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'climate_data_fusion_pipeline',
    default_args=default_args,
    description='Climate Data Fusion Pipeline',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['climate', 'benchmark'],
)

download_noaa = PythonOperator(
    task_id='download_noaa',
    python_callable=download_noaa,
    dag=dag,
)

download_ecmwf = PythonOperator(
    task_id='download_ecmwf',
    python_callable=download_ecmwf,
    dag=dag,
)

download_jma = PythonOperator(
    task_id='download_jma',
    python_callable=download_jma,
    dag=dag,
)

download_metoffice = PythonOperator(
    task_id='download_metoffice',
    python_callable=download_metoffice,
    dag=dag,
)

download_bom = PythonOperator(
    task_id='download_bom',
    python_callable=download_bom,
    dag=dag,
)

normalize_noaa = PythonOperator(
    task_id='normalize_noaa',
    python_callable=normalize_noaa,
    dag=dag,
)

normalize_ecmwf = PythonOperator(
    task_id='normalize_ecmwf',
    python_callable=normalize_ecmwf,
    dag=dag,
)

normalize_jma = PythonOperator(
    task_id='normalize_jma',
    python_callable=normalize_jma,
    dag=dag,
)

normalize_metoffice = PythonOperator(
    task_id='normalize_metoffice',
    python_callable=normalize_metoffice,
    dag=dag,
)

normalize_bom = PythonOperator(
    task_id='normalize_bom',
    python_callable=normalize_bom,
    dag=dag,
)

merge_climate_data = PythonOperator(
    task_id='merge_climate_data',
    python_callable=merge_climate_data,
    dag=dag,
)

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