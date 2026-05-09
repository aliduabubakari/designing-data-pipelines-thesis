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
    'start_date': days_ago(1),
    'retries': 3,
    'retry_delay': datetime.timedelta(minutes=5),
}

def download_noaa():
    ftp = ftplib.FTP('ftp.noaa.gov')
    ftp.login()
    with open('noaa_data.csv', 'wb') as f:
        ftp.retrbinary('RETR weather/stations.csv', f.write)
    ftp.quit()

def download_ecmwf():
    response = requests.get('https://ecmwf.int/data/stations.csv')
    response.raise_for_status()
    with open('ecmwf_data.csv', 'wb') as f:
        f.write(response.content)

def download_jma():
    response = requests.get('https://jma.go.jp/weather/stations.csv')
    response.raise_for_status()
    with open('jma_data.csv', 'wb') as f:
        f.write(response.content)

def download_metoffice():
    response = requests.get('https://metoffice.gov.uk/data/stations.csv')
    response.raise_for_status()
    with open('metoffice_data.csv', 'wb') as f:
        f.write(response.content)

def download_bom():
    response = requests.get('https://bom.gov.au/observations/stations.csv')
    response.raise_for_status()
    with open('bom_data.csv', 'wb') as f:
        f.write(response.content)

def normalize_noaa():
    df = pd.read_csv('noaa_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_noaa_data.csv', index=False)

def normalize_ecmwf():
    df = pd.read_csv('ecmwf_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_ecmwf_data.csv', index=False)

def normalize_jma():
    df = pd.read_csv('jma_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_jma_data.csv', index=False)

def normalize_metoffice():
    df = pd.read_csv('metoffice_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_metoffice_data.csv', index=False)

def normalize_bom():
    df = pd.read_csv('bom_data.csv')
    # Add normalization logic here
    df.to_csv('normalized_bom_data.csv', index=False)

def merge_climate_data():
    dfs = []
    for filename in ['normalized_noaa_data.csv', 'normalized_ecmwf_data.csv', 
                    'normalized_jma_data.csv', 'normalized_metoffice_data.csv', 
                    'normalized_bom_data.csv']:
        dfs.append(pd.read_csv(filename))
    
    merged_df = pd.concat(dfs, ignore_index=True)
    merged_df.to_parquet('unified_climate_dataset.parquet', index=False)

with DAG(
    'climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download and merge climate data from multiple sources',
    schedule_interval='@daily',
    catchup=False,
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

    # Set up dependencies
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