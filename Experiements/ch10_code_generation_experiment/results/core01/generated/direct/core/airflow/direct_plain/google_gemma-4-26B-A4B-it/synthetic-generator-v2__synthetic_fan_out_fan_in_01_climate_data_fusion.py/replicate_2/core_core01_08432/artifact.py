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
def download_data_task(agency_name, source_url, output_file):
    logger.info(f"Downloading {agency_name} data from {source_url}")
    logger.info(f"Saved to {output_file}")
    return output_file

def normalize_data_task(agency_name, input_file, output_file):
    logger.info(f"Normalizing {agency_name} data from {input_file}")
    logger.info(f"Saved to {output_file}")
    return output_file

def merge_data_task(input_files):
    logger.info(f"Merging the following files: {input_files}")
    logger.info("Outputting unified_climate_dataset.parquet")
    return "unified_climate_dataset.parquet"

def create_dag():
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
            python_callable=download_data_task,
            op_kwargs={
                'agency_name': 'NOAA',
                'source_url': 'ftp://noaa.gov/weather/stations.csv',
                'output_file': 'noaa_data.csv'
            }
        )

        download_ecmwf = PythonOperator(
            task_id='download_ecmwf',
            python_callable=download_data_task,
            op_kwargs={
                'agency_name': 'ECMWF',
                'source_url': 'https://ecmwf.int/data/stations.csv',
                'output_file': 'ecmwf_data.csv'
            }
        )

        download_jma = PythonOperator(
            task_id='download_jma',
            python_callable=download_data_task,
            op_kwargs={
                'agency_name': 'JMA',
                'source_url': 'https://jma.go.jp/weather/stations.csv',
                'output_file': 'jma_data.csv'
            }
        )

        download_metoffice = PythonOperator(
            task_id='download_metoffice',
            python_callable=download_data_task,
            op_kwargs={
                'agency_name': 'MetOffice',
                'source_url': 'https://metoffice.gov.uk/data/stations.csv',
                'output_file': 'metoffice_data.csv'
            }
        )

        download_bom = PythonOperator(
            task_id='download_bom',
            python_callable=download_data_task,
            op_kwargs={
                'agency_name': 'BOM',
                'source_url': 'https://bom.gov.au/observations/stations.csv',
                'output_file': 'bom_data.csv'
            }
        )

        # --- Normalization Tasks ---

        normalize_noaa = PythonOperator(
            task_id='normalize_noaa',
            python_callable=normalize_data_task,
            op_kwargs={
                'agency_name': 'NOAA',
                'input_file': 'noaa_data.csv',
                'output_file': 'normalized_noaa_data.csv'
            }
        )

        normalize_ecmwf = PythonOperator(
            task_id='normalize_ecmwf',
            python_callable=normalize_data_task,
            op_kwargs={
                'agency_name': 'ECMWF',
                'input_file': 'ecmwf_data.csv',
                'output_file': 'normalized_ecmwf_data.csv'
            }
        )

        normalize_jma = PythonOperator(
            task_id='normalize_jma',
            python_callable=normalize_data_task,
            op_kwargs={
                'agency_name': 'JMA',
                'input_file': 'jma_data.csv',
                'output_file': 'normalized_jma_data.csv'
            }
        )

        normalize_metoffice = PythonOperator(
            task_id='normalize_metoffice',
            python_callable=normalize_data_task,
            op_kwargs={
                'agency_name': 'MetOffice',
                'input_file': 'metoffice_data.csv',
                'output_file': 'normalized_metoffice_data.csv'
            }
        )

        normalize_bom = PythonOperator(
            task_id='normalize_bom',
            python_callable=normalize_data_task,
            op_kwargs={
                'agency_name': 'BOM',
                'input_file': 'bom_data.csv',
                'output_file': 'normalized_bom_data.csv'
            }
        )

        # --- Merge Task (Fan-in) ---

        merge_climate_data = PythonOperator(
            task_id='merge_climate_data',
            python_callable=merge_data_task,
            op_kwargs={
                'input_files': [
                    'normalized_noaa_data.csv',
                    'normalized_ecmwf_data.csv',
                    'normalized_jma_data.csv',
                    'normalized_metoffice_data.csv',
                    'normalized_bom_data.csv'
                ]
            }
        )

        # --- Dependencies ---

        # Fan-out and Normalization chains
        download_noaa >> normalize_noaa
        download_ecmwf >> normalize_ecmwf
        download_jma >> normalize_jma
        download_metoffice >> normalize_metoffice
        download_bom >> normalize_bom

        # Fan-in
        [
            normalize_noaa,
            normalize_ecmwf,
            normalize_jma,
            normalize_metoffice,
            normalize_bom
        ] >> merge_climate_data

    return dag

dag_instance = create_dag()