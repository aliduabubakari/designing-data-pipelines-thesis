from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments based on pipeline description
default_args = {
    'owner': 'climate_data_team',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Mock functions to simulate the logic described in the pipeline
def download_noaa_func():
    print("Downloading NOAA weather-station CSV data from ftp://noaa.gov/weather/stations.csv")
    # Logic to save noaa_data.csv would go here

def download_ecmwf_func():
    print("Downloading ECMWF weather-station CSV data from https://ecmwf.int/data/stations.csv")
    # Logic to save ecmwf_data.csv would go here

def download_jma_func():
    print("Downloading JMA weather-station CSV data from https://jma.go.jp/weather/stations.csv")
    # Logic to save jma_data.csv would go here

def download_metoffice_func():
    print("Downloading MetOffice weather-station CSV data from https://metoffice.gov.uk/data/stations.csv")
    # Logic to save metoffice_data.csv would go here

def download_bom_func():
    print("Downloading BOM weather-station CSV data from https://bom.gov.au/observations/stations.csv")
    # Logic to save bom_data.csv would go here

def normalize_noaa_func():
    print("Normalizing noaa_data.csv into normalized_noaa_data.csv")

def normalize_ecmwf_func():
    print("Normalizing ecmwf_data.csv into normalized_ecmwf_data.csv")

def normalize_jma_func():
    print("Normalizing jma_data.csv into normalized_jma_data.csv")

def normalize_metoffice_func():
    print("Normalizing metoffice_data.csv into normalized_metoffice_data.csv")

def normalize_bom_func():
    print("Normalizing bom_data.csv into normalized_bom_data.csv")

def merge_climate_data_func():
    print("Merging normalized_noaa_data.csv, normalized_ecmwf_data.csv, "
          "normalized_jma_data.csv, normalized_metoffice_data.csv, "
          "and normalized_bom_data.csv into unified_climate_dataset.parquet")

with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download weather-station data from five meteorological agencies and merge into a unified dataset',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['climate', 'fan_out_fan_in'],
) as dag:

    # --- Download Tasks (Fan Out) ---
    download_noaa = PythonOperator(
        task_id='download_noaa',
        python_callable=download_noaa_func
    )

    download_ecmwf = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_ecmwf_func
    )

    download_jma = PythonOperator(
        task_id='download_jma',
        python_callable=download_jma_func
    )

    download_metoffice = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_metoffice_func
    )

    download_bom = PythonOperator(
        task_id='download_bom',
        python_callable=download_bom_func
    )

    # --- Normalization Tasks ---
    normalize_noaa = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_noaa_func
    )

    normalize_ecmwf = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_ecmwf_func
    )

    normalize_jma = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_jma_func
    )

    normalize_metoffice = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_metoffice_func
    )

    normalize_bom = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_bom_func
    )

    # --- Merge Task (Fan In) ---
    merge_climate_data = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data_func
    )

    # --- Define Dependencies ---
    
    # Fan out: Downloads to Normalization
    download_noaa >> normalize_noaa
    download_ecmwf >> normalize_ecmwf
    download_jma >> normalize_jma
    download_metoffice >> normalize_metoffice
    download_bom >> normalize_bom

    # Fan in: Normalization to Merge
    [
        normalize_noaa, 
        normalize_ecmwf, 
        normalize_jma, 
        normalize_metoffice, 
        normalize_bom
    ] >> merge_climate_data