from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator

# Configure logging
logger = logging.getLogger(__name__)

# Default arguments based on pipeline description
DEFAULT_ARGS = {
    'owner': 'climate_data_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Mock functions to simulate the logic described in the pipeline
def download_task(agency: str, source_url: str):
    logger.info(f"Downloading {agency} data from {source_url}")
    # In a real scenario, this would use requests or an FTP client
    # and save to a specific path like /tmp/{agency}_data.csv
    logger.info(f"Successfully downloaded {agency}_data.csv")

def normalize_task(agency: str):
    logger.info(f"Normalizing {agency} data into target format")
    # In a real scenario, this would read {agency}_data.csv and write normalized_{agency}_data.csv
    logger.info(f"Successfully created normalized_{agency}_data.csv")

def merge_task():
    logger.info("Merging all normalized datasets: NOAA, ECMWF, JMA, MetOffice, BOM")
    # In a real scenario, this would read all 5 normalized CSVs and write unified_climate_dataset.parquet
    logger.info("Successfully created unified_climate_dataset.parquet")

with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=DEFAULT_ARGS,
    description='Download weather-station data from five meteorological agencies, normalize, and merge.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['climate', 'fan_out_fan_in'],
) as dag:

    # --- Download Tasks (Fan-out) ---
    
    download_noaa = PythonOperator(
        task_id='download_noaa',
        python_callable=download_task,
        op_kwargs={'agency': 'noaa', 'source_url': 'ftp://noaa.gov/weather/stations.csv'},
    )

    download_ecmwf = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_task,
        op_kwargs={'agency': 'ecmwf', 'source_url': 'https://ecmwf.int/data/stations.csv'},
    )

    download_jma = PythonOperator(
        task_id='download_jma',
        python_callable=download_task,
        op_kwargs={'agency': 'jma', 'source_url': 'https://jma.go.jp/weather/stations.csv'},
    )

    download_metoffice = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_task,
        op_kwargs={'agency': 'metoffice', 'source_url': 'https://metoffice.gov.uk/data/stations.csv'},
    )

    download_bom = PythonOperator(
        task_id='download_bom',
        python_callable=download_task,
        op_kwargs={'agency': 'bom', 'source_url': 'https://bom.gov.au/observations/stations.csv'},
    )

    # --- Normalization Tasks ---

    normalize_noaa = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_task,
        op_kwargs={'agency': 'noaa'},
    )

    normalize_ecmwf = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_task,
        op_kwargs={'agency': 'ecmwf'},
    )

    normalize_jma = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_task,
        op_kwargs={'agency': 'jma'},
    )

    normalize_metoffice = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_task,
        op_kwargs={'agency': 'metoffice'},
    )

    normalize_bom = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_task,
        op_kwargs={'agency': 'bom'},
    )

    # --- Merge Task (Fan-in) ---

    merge_climate_data = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_task,
    )

    # --- Dependency Mapping ---

    # Fan-out: Downloads -> Normalization
    download_noaa >> normalize_noaa
    download_ecmwf >> normalize_ecmwf
    download_jma >> normalize_jma
    download_metoffice >> normalize_metoffice
    download_bom >> normalize_bom

    # Fan-in: Normalization -> Merge
    [
        normalize_noaa,
        normalize_ecmwf,
        normalize_jma,
        normalize_metoffice,
        normalize_bom
    ] >> merge_climate_data