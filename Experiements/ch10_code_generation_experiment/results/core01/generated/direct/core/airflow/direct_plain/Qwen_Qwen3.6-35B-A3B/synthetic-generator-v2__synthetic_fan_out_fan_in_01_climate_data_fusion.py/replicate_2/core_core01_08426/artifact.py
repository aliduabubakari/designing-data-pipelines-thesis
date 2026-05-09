from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd

default_args = {
    'owner': 'airflow',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
    'timezone': 'UTC',
}

with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['climate', 'fan_out_fan_in'],
) as dag:

    def download_noaa():
        with open('noaa_data.csv', 'w') as f:
            f.write('station_id,temperature,precipitation\n')

    def download_ecmwf():
        with open('ecmwf_data.csv', 'w') as f:
            f.write('station_id,temperature,precipitation\n')

    def download_jma():
        with open('jma_data.csv', 'w') as f:
            f.write('station_id,temperature,precipitation\n')

    def download_metoffice():
        with open('metoffice_data.csv', 'w') as f:
            f.write('station_id,temperature,precipitation\n')

    def download_bom():
        with open('bom_data.csv', 'w') as f:
            f.write('station_id,temperature,precipitation\n')

    def normalize_noaa():
        with open('noaa_data.csv', 'r') as f:
            data = f.read()
        with open('normalized_noaa_data.csv', 'w') as f:
            f.write(data.replace('station_id', 'id').replace('temperature', 'temp_c').replace('precipitation', 'rain_mm'))

    def normalize_ecmwf():
        with open('ecmwf_data.csv', 'r') as f:
            data = f.read()
        with open('normalized_ecmwf_data.csv', 'w') as f:
            f.write(data.replace('station_id', 'id').replace('temperature', 'temp_c').replace('precipitation', 'rain_mm'))

    def normalize_jma():
        with open('jma_data.csv', 'r') as f:
            data = f.read()
        with open('normalized_jma_data.csv', 'w') as f:
            f.write(data.replace('station_id', 'id').replace('temperature', 'temp_c').replace('precipitation', 'rain_mm'))

    def normalize_metoffice():
        with open('metoffice_data.csv', 'r') as f:
            data = f.read()
        with open('normalized_metoffice_data.csv', 'w') as f:
            f.write(data.replace('station_id', 'id').replace('temperature', 'temp_c').replace('precipitation', 'rain_mm'))

    def normalize_bom():
        with open('bom_data.csv', 'r') as f:
            data = f.read()
        with open('normalized_bom_data.csv', 'w') as f:
            f.write(data.replace('station_id', 'id').replace('temperature', 'temp_c').replace('precipitation', 'rain_mm'))

    def merge_climate_data():
        sources = ['noaa', 'ecmwf', 'jma', 'metoffice', 'bom']
        dfs = []
        for src in sources:
            df = pd.read_csv(f'normalized_{src}_data.csv')
            df['source_agency'] = src
            dfs.append(df)
        unified = pd.concat(dfs, ignore_index=True)
        unified.to_parquet('unified_climate_dataset.parquet', index=False)

    t_download_noaa = PythonOperator(task_id='download_noaa', python_callable=download_noaa)
    t_download_ecmwf = PythonOperator(task_id='download_ecmwf', python_callable=download_ecmwf)
    t_download_jma = PythonOperator(task_id='download_jma', python_callable=download_jma)
    t_download_metoffice = PythonOperator(task_id='download_metoffice', python_callable=download_metoffice)
    t_download_bom = PythonOperator(task_id='download_bom', python_callable=download_bom)

    t_normalize_noaa = PythonOperator(task_id='normalize_noaa', python_callable=normalize_noaa)
    t_normalize_ecmwf = PythonOperator(task_id='normalize_ecmwf', python_callable=normalize_ecmwf)
    t_normalize_jma = PythonOperator(task_id='normalize_jma', python_callable=normalize_jma)
    t_normalize_metoffice = PythonOperator(task_id='normalize_metoffice', python_callable=normalize_metoffice)
    t_normalize_bom = PythonOperator(task_id='normalize_bom', python_callable=normalize_bom)

    t_merge = PythonOperator(task_id='merge_climate_data', python_callable=merge_climate_data)

    t_download_noaa >> t_normalize_noaa
    t_download_ecmwf >> t_normalize_ecmwf
    t_download_jma >> t_normalize_jma
    t_download_metoffice >> t_normalize_metoffice
    t_download_bom >> t_normalize_bom

    [t_normalize_noaa, t_normalize_ecmwf, t_normalize_jma, t_normalize_metoffice, t_normalize_bom] >> t_merge