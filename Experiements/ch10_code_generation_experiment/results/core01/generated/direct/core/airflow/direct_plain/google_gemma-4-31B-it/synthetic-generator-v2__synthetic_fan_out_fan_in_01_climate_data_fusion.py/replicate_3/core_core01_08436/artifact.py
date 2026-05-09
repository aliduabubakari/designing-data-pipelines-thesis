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

# --- Task Implementations ---

def download_data(url, output_file):
    """
    Generic function to handle http_request mechanism for downloading CSVs.
    """
    print(f"Downloading data from {url} to {output_file}...")
    # In a real scenario, we would use requests.get(url) and write to file
    # For this executable DAG, we simulate the file creation
    with open(output_file, 'w') as f:
        f.write("timestamp,station,value\n2024-01-01,S1,10.5")
    print(f"Successfully saved {output_file}")

def normalize_data(input_file, output_file):
    """
    Generic function to handle normalization logic.
    """
    print(f"Normalizing {input_file} into {output_file}...")
    with open(input_file, 'r') as f_in:
        data = f_in.read()
    
    # Simulate normalization transformation
    normalized_data = data.upper() 
    
    with open(output_file, 'w') as f_out:
        f_out.write(normalized_data)
    print(f"Successfully normalized to {output_file}")

def merge_datasets(input_files, output_file):
    """
    Generic function to merge multiple normalized files into a parquet-like output.
    """
    print(f"Merging files: {input_files} into {output_file}...")
    merged_content = ""
    for file in input_files:
        with open(file, 'r') as f:
            merged_content += f.read() + "\n"
    
    with open(output_file, 'w') as f:
        f.write(merged_content)
    print(f"Unified climate dataset created: {output_file}")

# --- DAG Definition ---

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion',
    name='climate_data_fusion_pipeline',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['climate', 'fan_out_fan_in'],
) as dag:

    # Source configurations
    sources = {
        'noaa': {'url': 'ftp://noaa.gov/weather/stations.csv', 'raw': 'noaa_data.csv', 'norm': 'normalized_noaa_data.csv'},
        'ecmwf': {'url': 'https://ecmwf.int/data/stations.csv', 'raw': 'ecmwf_data.csv', 'norm': 'normalized_ecmwf_data.csv'},
        'jma': {'url': 'https://jma.go.jp/weather/stations.csv', 'raw': 'jma_data.csv', 'norm': 'normalized_jma_data.csv'},
        'metoffice': {'url': 'https://metoffice.gov.uk/data/stations.csv', 'raw': 'metoffice_data.csv', 'norm': 'normalized_metoffice_data.csv'},
        'bom': {'url': 'https://bom.gov.au/observations/stations.csv', 'raw': 'bom_data.csv', 'norm': 'normalized_bom_data.csv'},
    }

    normalized_files = []

    # Fan-out: Create download and normalize tasks for each agency
    for agency, config in sources.items():
        download_task = PythonOperator(
            task_id=f'download_{agency}',
            python_callable=download_data,
            op_kwargs={'url': config['url'], 'output_file': config['raw']},
        )

        normalize_task = PythonOperator(
            task_id=f'normalize_{agency}',
            python_callable=normalize_data,
            op_kwargs={'input_file': config['raw'], 'output_file': config['norm']},
        )

        download_task >> normalize_task
        normalized_files.append(config['norm'])

    # Fan-in: Merge all normalized outputs
    merge_climate_data = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_datasets,
        op_kwargs={
            'input_files': normalized_files,
            'output_file': 'unified_climate_dataset.parquet'
        },
    )

    # Set dependencies for the merge task (all normalize tasks must complete)
    # We iterate through the sources to link the normalize_ tasks to the merge task
    for agency in sources.keys():
        # We use the task_id to find the task object in the DAG
        dag.get_task(f'normalize_{agency}') >> merge_climate_data