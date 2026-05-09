import datetime
import requests
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments as per pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Mock implementation of download logic
def download_data(source_name, url, output_file):
    print(f"Downloading data from {source_name} at {url}...")
    # In a real scenario, we would use requests.get(url) or ftplib for NOAA
    # For this executable DAG, we simulate the file creation
    with open(output_file, 'w') as f:
        f.write(f"raw_data_from_{source_name}")
    print(f"Successfully saved to {output_file}")

# Mock implementation of normalization logic
def normalize_data(source_name, input_file, output_file):
    print(f"Normalizing {source_name} data from {input_file}...")
    with open(input_file, 'r') as f:
        data = f.read()
    with open(output_file, 'w') as f:
        f.write(f"normalized_{data}")
    print(f"Successfully saved to {output_file}")

# Mock implementation of merge logic
def merge_data(input_files, output_file):
    print(f"Merging files: {input_files} into {output_file}...")
    merged_content = []
    for file in input_files:
        with open(file, 'r') as f:
            merged_content.append(f.read())
    with open(output_file, 'w') as f:
        f.write("\n".join(merged_content))
    print(f"Unified climate dataset created at {output_file}")

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion',
    name='climate_data_fusion_pipeline',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['climate', 'fan_out_fan_in'],
) as dag:

    # --- Source Configurations ---
    sources = {
        'noaa': {'url': 'ftp://noaa.gov/weather/stations.csv', 'raw': 'noaa_data.csv', 'norm': 'normalized_noaa_data.csv'},
        'ecmwf': {'url': 'https://ecmwf.int/data/stations.csv', 'raw': 'ecmwf_data.csv', 'norm': 'normalized_ecmwf_data.csv'},
        'jma': {'url': 'https://jma.go.jp/weather/stations.csv', 'raw': 'jma_data.csv', 'norm': 'normalized_jma_data.csv'},
        'metoffice': {'url': 'https://metoffice.gov.uk/data/stations.csv', 'raw': 'metoffice_data.csv', 'norm': 'normalized_metoffice_data.csv'},
        'bom': {'url': 'https://bom.gov.au/observations/stations.csv', 'raw': 'bom_data.csv', 'norm': 'normalized_bom_data.csv'},
    }

    # --- Fan Out: Download and Normalize ---
    normalization_tasks = []
    
    for key, config in sources.items():
        download_task = PythonOperator(
            task_id=f'download_{key}',
            python_callable=download_data,
            op_kwargs={
                'source_name': key.upper(),
                'url': config['url'],
                'output_file': config['raw']
            }
        )

        normalize_task = PythonOperator(
            task_id=f'normalize_{key}',
            python_callable=normalize_data,
            op_kwargs={
                'source_name': key.upper(),
                'input_file': config['raw'],
                'output_file': config['norm']
            }
        )

        download_task >> normalize_task
        normalization_tasks.append(normalize_task)

    # --- Fan In: Merge ---
    normalized_files = [config['norm'] for config in sources.values()]
    
    merge_climate_data = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_data,
        op_kwargs={
            'input_files': normalized_files,
            'output_file': 'unified_climate_dataset.parquet'
        }
    )

    # Set dependencies for the merge task to wait for all normalization tasks
    normalization_tasks >> merge_climate_data