from datetime import datetime, timedelta
import requests
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments as per pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# --- Task Implementations ---

def download_data(url, output_file):
    """Generic function to handle HTTP/FTP downloads."""
    print(f"Downloading data from {url} to {output_file}...")
    # In a real scenario, we would use requests.get(url) or ftplib
    # For this executable DAG, we simulate the file creation
    with open(output_file, 'w') as f:
        f.write("timestamp,station,temp,humidity\n2024-01-01,S1,15.5,60")
    print(f"Successfully saved to {output_file}")

def normalize_data(input_file, output_file):
    """Generic function to normalize CSV data."""
    print(f"Normalizing {input_file} to {output_file}...")
    # Simulate normalization logic
    df = pd.read_csv(input_file)
    df['source'] = input_file.split('_')[0]
    df.to_csv(output_file, index=False)
    print(f"Successfully normalized to {output_file}")

def merge_data(input_files, output_file):
    """Merges multiple normalized CSVs into a single Parquet file."""
    print(f"Merging files: {input_files} into {output_file}...")
    dfs = [pd.read_csv(f) for f in input_files]
    unified_df = pd.concat(dfs, ignore_index=True)
    # Note: requires 'pyarrow' or 'fastparquet' installed
    unified_df.to_parquet(output_file, index=False)
    print(f"Successfully created unified dataset: {output_file}")

# --- DAG Definition ---

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['climate', 'fan_out_fan_in'],
) as dag:

    # Source configurations
    sources = {
        'noaa': 'ftp://noaa.gov/weather/stations.csv',
        'ecmwf': 'https://ecmwf.int/data/stations.csv',
        'jma': 'https://jma.go.jp/weather/stations.csv',
        'metoffice': 'https://metoffice.gov.uk/data/stations.csv',
        'bom': 'https://bom.gov.au/observations/stations.csv'
    }

    normalized_files = []

    # Fan-out: Create download and normalize tasks for each source
    for source_id, url in sources.items():
        raw_file = f"{source_id}_data.csv"
        norm_file = f"normalized_{source_id}_data.csv"
        normalized_files.append(norm_file)

        download_task = PythonOperator(
            task_id=f'download_{source_id}',
            python_callable=download_data,
            op_kwargs={'url': url, 'output_file': raw_file},
        )

        normalize_task = PythonOperator(
            task_id=f'normalize_{source_id}',
            python_callable=normalize_data,
            op_kwargs={'input_file': raw_file, 'output_file': norm_file},
        )

        download_task >> normalize_task

    # Fan-in: Merge all normalized files
    merge_climate_data = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_data,
        op_kwargs={
            'input_files': normalized_files,
            'output_file': 'unified_climate_dataset.parquet'
        },
    )

    # Set dependencies for the merge task
    # We need to find all normalize tasks to set them as upstream
    for source_id in sources.keys():
        # This dynamically links the normalize_{source} task to the merge task
        dag.get_task(f'normalize_{source_id}') >> merge_climate_data