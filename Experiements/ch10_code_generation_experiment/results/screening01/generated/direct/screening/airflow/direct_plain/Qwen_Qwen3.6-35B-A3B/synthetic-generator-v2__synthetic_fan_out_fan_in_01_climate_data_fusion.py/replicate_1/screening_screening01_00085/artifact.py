from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def download_noaa(**kwargs):
    # Download NOAA weather-station CSV data from FTP
    pass

def download_ecmwf(**kwargs):
    # Download ECMWF weather-station CSV data from API
    pass

def download_jma(**kwargs):
    # Download JMA weather-station CSV data from API
    pass

def download_metoffice(**kwargs):
    # Download MetOffice weather-station CSV data from API
    pass

def download_bom(**kwargs):
    # Download BOM weather-station CSV data from API
    pass

def normalize_noaa(**kwargs):
    # Normalize NOAA data into shared target format
    pass

def normalize_ecmwf(**kwargs):
    # Normalize ECMWF data into shared target format
    pass

def normalize_jma(**kwargs):
    # Normalize JMA data into shared target format
    pass

def normalize_metoffice(**kwargs):
    # Normalize MetOffice data into shared target format
    pass

def normalize_bom(**kwargs):
    # Normalize BOM data into shared target format
    pass

def merge_climate_data(**kwargs):
    # Merge normalized datasets into unified parquet output
    pass

with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['climate', 'fan_out_fan_in'],
) as dag:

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

    t_merge_climate_data = PythonOperator(task_id='merge_climate_data', python_callable=merge_climate_data)

    # Fan-out dependencies
    t_download_noaa >> t_normalize_noaa
    t_download_ecmwf >> t_normalize_ecmwf
    t_download_jma >> t_normalize_jma
    t_download_metoffice >> t_normalize_metoffice
    t_download_bom >> t_normalize_bom

    # Fan-in dependencies
    t_normalize_noaa >> t_merge_climate_data
    t_normalize_ecmwf >> t_merge_climate_data
    t_normalize_jma >> t_merge_climate_data
    t_normalize_metoffice >> t_merge_climate_data
    t_normalize_bom >> t_merge_climate_data