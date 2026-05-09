import os
import pandas as pd
import requests
from ftplib import FTP
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 3,
    'retry_delay': datetime.timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'climate_data_fusion_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Download weather-station data from five meteorological agencies, normalize each source independently, and merge the normalized outputs into one unified climate dataset',
    tags=['climate', 'batch', 'fan_out_fan_in'],
)

# Base directory for data files
DATA_DIR = '/tmp/climate_data'
os.makedirs(DATA_DIR, exist_ok=True)

# Download tasks
def download_noaa(**context):
    """Download NOAA weather-station CSV data from FTP."""
    file_path = os.path.join(DATA_DIR, 'noaa_data.csv')
    # Simulate FTP download - in reality, would connect to ftp://noaa.gov/weather/stations.csv
    try:
        # Create dummy data for demonstration
        dummy_data = pd.DataFrame({
            'station_id': ['NOAA_001', 'NOAA_002'],
            'temperature': [20.5, 22.1],
            'humidity': [65, 70],
            'timestamp': [datetime.now(), datetime.now()]
        })
        dummy_data.to_csv(file_path, index=False)
        print(f"Downloaded NOAA data to {file_path}")
    except Exception as e:
        print(f"Failed to download NOAA data: {e}")
        raise

def download_ecmwf(**context):
    """Download ECMWF weather-station CSV data from HTTP API."""
    file_path = os.path.join(DATA_DIR, 'ecmwf_data.csv')
    try:
        # Simulate HTTP download - in reality, would GET from https://ecmwf.int/data/stations.csv
        dummy_data = pd.DataFrame({
            'station_id': ['ECMWF_001', 'ECMWF_002'],
            'temp_c': [18.3, 19.7],
            'rh_percent': [60, 68],
            'date_time': [datetime.now(), datetime.now()]
        })
        dummy_data.to_csv(file_path, index=False)
        print(f"Downloaded ECMWF data to {file_path}")
    except Exception as e:
        print(f"Failed to download ECMWF data: {e}")
        raise

def download_jma(**context):
    """Download JMA weather-station CSV data from HTTP API."""
    file_path = os.path.join(DATA_DIR, 'jma_data.csv')
    try:
        # Simulate HTTP download - in reality, would GET from https://jma.go.jp/weather/stations.csv
        dummy_data = pd.DataFrame({
            'station_code': ['JMA_001', 'JMA_002'],
            'temperature_c': [21.2, 23.4],
            'humidity_pct': [72, 75],
            'observation_time': [datetime.now(), datetime.now()]
        })
        dummy_data.to_csv(file_path, index=False)
        print(f"Downloaded JMA data to {file_path}")
    except Exception as e:
        print(f"Failed to download JMA data: {e}")
        raise

def download_metoffice(**context):
    """Download MetOffice weather-station CSV data from HTTP API."""
    file_path = os.path.join(DATA_DIR, 'metoffice_data.csv')
    try:
        # Simulate HTTP download - in reality, would GET from https://metoffice.gov.uk/data/stations.csv
        dummy_data = pd.DataFrame({
            'station': ['MET_001', 'MET_002'],
            'temp': [19.8, 20.3],
            'humid': [63, 66],
            'time': [datetime.now(), datetime.now()]
        })
        dummy_data.to_csv(file_path, index=False)
        print(f"Downloaded MetOffice data to {file_path}")
    except Exception as e:
        print(f"Failed to download MetOffice data: {e}")
        raise

def download_bom(**context):
    """Download BOM weather-station CSV data from HTTP API."""
    file_path = os.path.join(DATA_DIR, 'bom_data.csv')
    try:
        # Simulate HTTP download - in reality, would GET from https://bom.gov.au/observations/stations.csv
        dummy_data = pd.DataFrame({
            'station_id': ['BOM_001', 'BOM_002'],
            'air_temp': [17.9, 18.5],
            'rel_humidity': [58, 62],
            'obs_time': [datetime.now(), datetime.now()]
        })
        dummy_data.to_csv(file_path, index=False)
        print(f"Downloaded BOM data to {file_path}")
    except Exception as e:
        print(f"Failed to download BOM data: {e}")
        raise

# Normalization tasks
def normalize_noaa(**context):
    """Normalize NOAA data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'noaa_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_noaa_data.csv')
    
    df = pd.read_csv(input_path)
    # Normalize to standard format
    normalized = pd.DataFrame({
        'station_id': df['station_id'],
        'temperature_c': df['temperature'],
        'humidity_percent': df['humidity'],
        'timestamp': pd.to_datetime(df['timestamp']),
        'source': 'NOAA'
    })
    normalized.to_csv(output_path, index=False)
    print(f"Normalized NOAA data saved to {output_path}")

def normalize_ecmwf(**context):
    """Normalize ECMWF data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'ecmwf_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_ecmwf_data.csv')
    
    df = pd.read_csv(input_path)
    # Normalize to standard format
    normalized = pd.DataFrame({
        'station_id': df['station_id'],
        'temperature_c': df['temp_c'],
        'humidity_percent': df['rh_percent'],
        'timestamp': pd.to_datetime(df['date_time']),
        'source': 'ECMWF'
    })
    normalized.to_csv(output_path, index=False)
    print(f"Normalized ECMWF data saved to {output_path}")

def normalize_jma(**context):
    """Normalize JMA data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'jma_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_jma_data.csv')
    
    df = pd.read_csv(input_path)
    # Normalize to standard format
    normalized = pd.DataFrame({
        'station_id': df['station_code'],
        'temperature_c': df['temperature_c'],
        'humidity_percent': df['humidity_pct'],
        'timestamp': pd.to_datetime(df['observation_time']),
        'source': 'JMA'
    })
    normalized.to_csv(output_path, index=False)
    print(f"Normalized JMA data saved to {output_path}")

def normalize_metoffice(**context):
    """Normalize MetOffice data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'metoffice_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_metoffice_data.csv')
    
    df = pd.read_csv(input_path)
    # Normalize to standard format
    normalized = pd.DataFrame({
        'station_id': df['station'],
        'temperature_c': df['temp'],
        'humidity_percent': df['humid'],
        'timestamp': pd.to_datetime(df['time']),
        'source': 'MetOffice'
    })
    normalized.to_csv(output_path, index=False)
    print(f"Normalized MetOffice data saved to {output_path}")

def normalize_bom(**context):
    """Normalize BOM data into the shared target format."""
    input_path = os.path.join(DATA_DIR, 'bom_data.csv')
    output_path = os.path.join(DATA_DIR, 'normalized_bom_data.csv')
    
    df = pd.read_csv(input_path)
    # Normalize to standard format
    normalized = pd.DataFrame({
        'station_id': df['station_id'],
        'temperature_c': df['air_temp'],
        'humidity_percent': df['rel_humidity'],
        'timestamp': pd.to_datetime(df['obs_time']),
        'source': 'BOM'
    })
    normalized.to_csv(output_path, index=False)
    print(f"Normalized BOM data saved to {output_path}")

# Merge task
def merge_climate_data(**context):
    """Merge the normalized climate datasets into one unified output."""
    normalized_files = [
        'normalized_noaa_data.csv',
        'normalized_ecmwf_data.csv',
        'normalized_jma_data.csv',
        'normalized_metoffice_data.csv',
        'normalized_bom_data.csv'
    ]
    
    all_data = []
    for file in normalized_files:
        file_path = os.path.join(DATA_DIR, file)
        if os.path.exists(file_path):
            df = pd.read_csv(file_path)
            all_data.append(df)
            print(f"Loaded {file} with {len(df)} records")
    
    if not all_data:
        raise ValueError("No normalized data files found to merge")
    
    # Merge all datasets
    unified_df = pd.concat(all_data, ignore_index=True)
    output_path = os.path.join(DATA_DIR, 'unified_climate_dataset.parquet')
    
    # Save as parquet
    unified_df.to_parquet(output_path, index=False)
    print(f"Merged {len(unified_df)} records into unified dataset at {output_path}")

# Create task instances
download_noaa_task = PythonOperator(
    task_id='download_noaa',
    python_callable=download_noaa,
    dag=dag,
)

download_ecmwf_task = PythonOperator(
    task_id='download_ecmwf',
    python_callable=download_ecmwf,
    dag=dag,
)

download_jma_task = PythonOperator(
    task_id='download_jma',
    python_callable=download_jma,
    dag=dag,
)

download_metoffice_task = PythonOperator(
    task_id='download_metoffice',
    python_callable=download_metoffice,
    dag=dag,
)

download_bom_task = PythonOperator(
    task_id='download_bom',
    python_callable=download_bom,
    dag=dag,
)

normalize_noaa_task = PythonOperator(
    task_id='normalize_noaa',
    python_callable=normalize_noaa,
    dag=dag,
)

normalize_ecmwf_task = PythonOperator(
    task_id='normalize_ecmwf',
    python_callable=normalize_ecmwf,
    dag=dag,
)

normalize_jma_task = PythonOperator(
    task_id='normalize_jma',
    python_callable=normalize_jma,
    dag=dag,
)

normalize_metoffice_task = PythonOperator(
    task_id='normalize_metoffice',
    python_callable=normalize_metoffice,
    dag=dag,
)

normalize_bom_task = PythonOperator(
    task_id='normalize_bom',
    python_callable=normalize_bom,
    dag=dag,
)

merge_climate_data_task = PythonOperator(
    task_id='merge_climate_data',
    python_callable=merge_climate_data,
    dag=dag,
)

# Set up dependencies (fan-out/fan-in pattern)
download_noaa_task >> normalize_noaa_task
download_ecmwf_task >> normalize_ecmwf_task
download_jma_task >> normalize_jma_task
download_metoffice_task >> normalize_metoffice_task
download_bom_task >> normalize_bom_task

# All normalize tasks must complete before merge
[normalize_noaa_task, normalize_ecmwf_task, normalize_jma_task, 
 normalize_metoffice_task, normalize_bom_task] >> merge_climate_data_task