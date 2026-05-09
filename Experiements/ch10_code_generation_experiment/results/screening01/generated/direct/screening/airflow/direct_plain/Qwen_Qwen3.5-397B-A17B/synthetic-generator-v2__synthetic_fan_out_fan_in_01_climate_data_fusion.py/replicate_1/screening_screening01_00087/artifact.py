import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'retries': 3,
    'retry_delay': datetime.timedelta(minutes=5),
}

def download_noaa(**context):
    print("Downloading NOAA data from ftp://noaa.gov/weather/stations.csv")
    with open('/tmp/noaa_data.csv', 'w') as f:
        f.write("station_id,date,temp\n")

def download_ecmwf(**context):
    print("Downloading ECMWF data from https://ecmwf.int/data/stations.csv")
    with open('/tmp/ecmwf_data.csv', 'w') as f:
        f.write("station_id,date,temp\n")

def download_jma(**context):
    print("Downloading JMA data from https://jma.go.jp/weather/stations.csv")
    with open('/tmp/jma_data.csv', 'w') as f:
        f.write("station_id,date,temp\n")

def download_metoffice(**context):
    print("Downloading MetOffice data from https://metoffice.gov.uk/data/stations.csv")
    with open('/tmp/metoffice_data.csv', 'w') as f:
        f.write("station_id,date,temp\n")

def download_bom(**context):
    print("Downloading BOM data from https://bom.gov.au/observations/stations.csv")
    with open('/tmp/bom_data.csv', 'w') as f:
        f.write("station_id,date,temp\n")

def normalize_noaa(**context):
    print("Normalizing NOAA data")
    with open('/tmp/normalized_noaa_data.csv', 'w') as f:
        f.write("normalized_id,date,temp_c\n")

def normalize_ecmwf(**context):
    print("Normalizing ECMWF data")
    with open('/tmp/normalized_ecmwf_data.csv', 'w') as f:
        f.write("normalized_id,date,temp_c\n")

def normalize_jma(**context):
    print("Normalizing JMA data")
    with open('/tmp/normalized_jma_data.csv', 'w') as f:
        f.write("normalized_id,date,temp_c\n")

def normalize_metoffice(**context):
    print("Normalizing MetOffice data")
    with open('/tmp/normalized_metoffice_data.csv', 'w') as f:
        f.write("normalized_id,date,temp_c\n")

def normalize_bom(**context):
    print("Normalizing BOM data")
    with open('/tmp/normalized_bom_data.csv', 'w') as f:
        f.write("normalized_id,date,temp_c\n")

def merge_climate_data(**context):
    print("Merging normalized datasets into unified_climate_dataset.parquet")
    with open('/tmp/unified_climate_dataset.parquet', 'w') as f:
        f.write("unified_binary_content")

with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Download, normalize, and merge weather-station data from five agencies.',
    tags=['climate', 'batch', 'fan_out_fan_in'],
) as dag:

    t_download_noaa = PythonOperator(
        task_id='download_noaa',
        python_callable=download_noaa,
    )

    t_download_ecmwf = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_ecmwf,
    )

    t_download_jma = PythonOperator(
        task_id='download_jma',
        python_callable=download_jma,
    )

    t_download_metoffice = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_metoffice,
    )

    t_download_bom = PythonOperator(
        task_id='download_bom',
        python_callable=download_bom,
    )

    t_normalize_noaa = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_noaa,
    )

    t_normalize_ecmwf = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_ecmwf,
    )

    t_normalize_jma = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_jma,
    )

    t_normalize_metoffice = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_metoffice,
    )

    t_normalize_bom = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_bom,
    )

    t_merge_climate_data = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data,
    )

    t_download_noaa >> t_normalize_noaa
    t_download_ecmwf >> t_normalize_ecmwf
    t_download_jma >> t_normalize_jma
    t_download_metoffice >> t_normalize_metoffice
    t_download_bom >> t_normalize_bom

    t_normalize_noaa >> t_merge_climate_data
    t_normalize_ecmwf >> t_merge_climate_data
    t_normalize_jma >> t_merge_climate_data
    t_normalize_metoffice >> t_merge_climate_data
    t_normalize_bom >> t_merge_climate_data