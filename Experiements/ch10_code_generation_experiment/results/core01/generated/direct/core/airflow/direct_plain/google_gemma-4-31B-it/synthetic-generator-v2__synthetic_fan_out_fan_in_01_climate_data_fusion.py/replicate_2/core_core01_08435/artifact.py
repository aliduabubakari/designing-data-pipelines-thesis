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

def download_data(source_name, url):
    print(f"Downloading data from {source_name} via {url}...")
    # In a real scenario, we would use requests.get(url) or ftplib for NOAA
    # For this executable DAG, we simulate the file creation
    filename = f"{source_name.lower()}_data.csv"
    with open(filename, "w") as f:
        f.write(f"header_col1,header_col2\nval1,val2")
    print(f"Successfully saved to {filename}")

def normalize_data(source_name):
    input_file = f"{source_name.lower()}_data.csv"
    output_file = f"normalized_{source_name.lower()}_data.csv"
    print(f"Normalizing {input_file} to {output_file}...")
    # Simulate normalization logic
    with open(input_file, "r") as f_in:
        data = f_in.read()
    with open(output_file, "w") as f_out:
        f_out.write(f"normalized_header\n{data}")
    print(f"Successfully normalized {source_name} data.")

def merge_climate_data():
    sources = ['noaa', 'ecmwf', 'jma', 'metoffice', 'bom']
    input_files = [f"normalized_{s}_data.csv" for s in sources]
    output_file = "unified_climate_dataset.parquet"
    
    print(f"Merging files: {input_files} into {output_file}...")
    # Simulate merging and parquet conversion
    with open(output_file, "w") as f_out:
        for file in input_files:
            with open(file, "r") as f_in:
                f_out.write(f_in.read() + "\n")
    print("Unified climate dataset created successfully.")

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
        'noaa': 'ftp://noaa.gov/weather/stations.csv',
        'ecmwf': 'https://ecmwf.int/data/stations.csv',
        'jma': 'https://jma.go.jp/weather/stations.csv',
        'metoffice': 'https://metoffice.gov.uk/data/stations.csv',
        'bom': 'https://bom.gov.au/observations/stations.csv'
    }

    # Dynamic task generation for Fan-Out
    normalization_tasks = []
    
    for source, url in sources.items():
        # Download Task
        download_task = PythonOperator(
            task_id=f'download_{source}',
            python_callable=download_data,
            op_kwargs={'source_name': source, 'url': url},
        )

        # Normalize Task
        normalize_task = PythonOperator(
            task_id=f'normalize_{source}',
            python_callable=normalize_data,
            op_kwargs={'source_name': source},
        )

        # Dependency: download -> normalize
        download_task >> normalize_task
        normalization_tasks.append(normalize_task)

    # Fan-In: Merge Task
    merge_task = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data,
    )

    # Set dependencies: all normalization tasks must complete before merge
    normalization_tasks >> merge_task