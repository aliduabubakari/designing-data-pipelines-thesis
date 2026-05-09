import datetime
import ftplib
import requests
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': datetime.timedelta(minutes=5),
    'start_date': days_ago(1),
}

def download_noaa_func():
    ftp = ftplib.FTP('ftp.noaa.gov')
    ftp.login()
    with open('noaa_data.csv', 'wb') as f:
        ftp.retrbinary('RETR weather/stations.csv', f.write)
    ftp.quit()

def download_ecmwf_func():
    response = requests.get('https://ecmwf.int/data/stations.csv')
    response.raise_for_status()
    with open('ecmwf_data.csv', 'wb') as f:
        f.write(response.content)

def download_jma_func():
    response = requests.get('https://jma.go.jp/weather/stations.csv')
    response.raise_for_status()
    with open('jma_data.csv', 'wb') as f:
        f.write(response.content)

def download_metoffice_func():
    response = requests.get('https://metoffice.gov.uk/data/stations.csv')
    response.raise_for_status()
    with open('metoffice_data.csv', 'wb') as f:
        f.write(response.content)

def download_bom_func():
    response = requests.get('https://bom.gov.au/observations/stations.csv')
    response.raise_for_status()
    with open('bom_data.csv', 'wb') as f:
        f.write(response.content)

def normalize_noaa_func():
    df = pd.read_csv('noaa_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_noaa_data.csv', index=False)

def normalize_ecmwf_func():
    df = pd.read_csv('ecmwf_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_ecmwf_data.csv', index=False)

def normalize_jma_func():
    df = pd.read_csv('jma_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_jma_data.csv', index=False)

def normalize_metoffice_func():
    df = pd.read_csv('metoffice_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_metoffice_data.csv', index=False)

def normalize_bom_func():
    df = pd.read_csv('bom_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_bom_data.csv', index=False)

def merge_climate_data_func():
    dfs = []
    for file in [
        'normalized_noaa_data.csv',
        'normalized_ecmwf_data.csv',
        'normalized_jma_data.csv',
        'normalized_metoffice_data.csv',
        'normalized_bom_data.csv'
    ]:
        dfs.append(pd.read_csv(file))
    
    merged_df = pd.concat(dfs, ignore_index=True)
    merged_df.to_parquet('unified_climate_dataset.parquet', index=False)

with DAG(
    'climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download and merge climate data from multiple sources',
    schedule_interval='@daily',
    catchup=False,
    tags=['climate'],
) as dag:

    download_noaa = PythonOperator(
        task_id='download_noaa',
        python_callable=download_noaa_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    download_ecmwf = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_ecmwf_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    download_jma = PythonOperator(
        task_id='download_jma',
        python_callable=download_jma_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    download_metoffice = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_metoffice_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    download_bom = PythonOperator(
        task_id='download_bom',
        python_callable=download_bom_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    normalize_noaa = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_noaa_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    normalize_ecmwf = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_ecmwf_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    normalize_jma = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_jma_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    normalize_metoffice = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_metoffice_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    normalize_bom = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_bom_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )

    merge_climate_data = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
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