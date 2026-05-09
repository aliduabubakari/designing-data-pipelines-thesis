import datetime
import os
from pathlib import Path

import pandas as pd
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_go

# Define default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 3,
    'retry_delay': datetime.timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# Define DAG
dag = DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download weather-station data from five meteorological agencies, normalize each source independently, and merge the normalized outputs into one unified climate dataset.',
    schedule_interval='@daily',
    catchup=False,
    tags=['climate', 'fan_out_fan_in'],
)

# Define file paths
BASE_PATH = Path('/tmp/climate_data')
BASE_PATH.mkdir(parents=True, exist_ok=True)

NOAA_RAW_PATH = BASE_PATH / 'noaa_data.csv'
ECMWF_RAW_PATH = BASE_PATH / 'ecmwf_data.csv'
JMA_RAW_PATH = BASE_PATH / 'jma_data.csv'
METOFFICE_RAW_PATH = BASE_PATH / 'metoffice_data.csv'
BOM_RAW_PATH = BASE_PATH / 'bom_data.csv'

NOAA_NORM_PATH = BASE_PATH / 'normalized_noaa_data.csv'
ECMWF_NORM_PATH = BASE_PATH / 'normalized_ecmwf_data.csv'
JMA_NORM_PATH = BASE_PATH / 'normalized_jma_data.csv'
METOFFICE_NORM_PATH = BASE_PATH / 'normalized_metoffice_data.csv'
BOM_NORM_PATH = BASE_PATH / 'normalized_bom_data.csv'

UNIFIED_PATH = BASE_PATH / 'unified_climate_dataset.parquet'

# Download functions
def download_noaa():
    """Download NOAA weather-station CSV data."""
    # In a real implementation, this would use ftplib for FTP
    # For demonstration, we'll create a sample CSV
    data = {
        'station_id': ['NOAA001', 'NOAA002'],
        'temperature': [22.5, 18.3],
        'humidity': [65, 70],
        'pressure': [1013, 1012],
        'timestamp': ['2024-01-01 12:00:00', '2024-01-01 12:00:00']
    }
    df = pd.DataFrame(data)
    df.to_csv(NOAA_RAW_PATH, index=False)
    print(f"Downloaded NOAA data to {NOAA_RAW_PATH}")

def download_ecmwf():
    """Download ECMWF weather-station CSV data."""
    # In a real implementation, this would call the ECMWF API
    # For demonstration, we'll create a sample CSV
    data = {
        'station_code': ['ECMWF_A', 'ECMWF_B'],
        'temp_c': [20.1, 19.7],
        'humidity_pct': [68, 72],
        'pressure_hpa': [1012, 1011],
        'observation_time': ['2024-01-01T12:00:00', '2024-01-01T12:00:00']
    }
    df = pd.DataFrame(data)
    df.to_csv(ECMWF_RAW_PATH, index=False)
    print(f"Downloaded ECMWF data to {ECMWF_RAW_PATH}")

def download_jma():
    """Download JMA weather-station CSV data."""
    # In a real implementation, this would call the JMA API
    # For demonstration, we'll create a sample CSV
    data = {
        'id': ['JMA_01', 'JMA_02'],
        'temperature': [21.3, 17.8],
        'relative_humidity': [62, 75],
        'atmospheric_pressure': [1010, 1009],
        'observed_at': ['2024-01-01 12:00', '2024-01-01 12:00']
    }
    df = pd.DataFrame(data)
    df.to_csv(JMA_RAW_PATH, index=False)
    print(f"Downloaded JMA data to {JMA_RAW_PATH}")

def download_metoffice():
    """Download MetOffice weather-station CSV data."""
    # In a real implementation, this would call the MetOffice API
    # For demonstration, we'll create a sample CSV
    data = {
        'station': ['MET_1', 'MET_2'],
        'temp': [19.5, 18.9],
        'hum': [70, 68],
        'pres': [1013, 1014],
        'time': ['2024-01-01 12:00:00', '2024-01-01 12:00:00']
    }
    df = pd.DataFrame(data)
    df.to_csv(METOFFICE_RAW_PATH, index=False)
    print(f"Downloaded MetOffice data to {METOFFICE_RAW_PATH}")

def download_bom():
    """Download BOM weather-station CSV data."""
    # In a real implementation, this would call the BOM API
    # For demonstration, we'll create a sample CSV
    data = {
        'station_id': ['BOM_001', 'BOM_002'],
        'air_temp': [25.2, 23.7],
        'rel_humidity': [55, 60],
        'msl_pressure': [1012, 1013],
        'local_time': ['2024-01-01 12:00', '2024-01-01 12:00']
    }
    df = pd.DataFrame(data)
    df.to_csv(BOM_RAW_PATH, index=False)
    print(f"Downloaded BOM data to {BOM_RAW_PATH}")

# Normalization functions
def normalize_noaa():
    """Normalize NOAA data into the shared target format."""
    if not NOAA_RAW_PATH.exists():
        raise FileNotFoundError(f"Raw NOAA data not found at {NOAA_RAW_PATH}")
    
    df = pd.read_csv(NOAA_RAW_PATH)
    # Normalize to common schema
    normalized_df = pd.DataFrame({
        'station_id': df['station_id'],
        'temperature_c': df['temperature'],
        'humidity_percent': df['humidity'],
        'pressure_hpa': df['pressure'],
        'timestamp': pd.to_datetime(df['timestamp']),
        'source': 'noaa'
    })
    normalized_df.to_csv(NOAA_NORM_PATH, index=False)
    print(f"Normalized NOAA data saved to {NOAA_NORM_PATH}")

def normalize_ecmwf():
    """Normalize ECMWF data into the shared target format."""
    if not ECMWF_RAW_PATH.exists():
        raise FileNotFoundError(f"Raw ECMWF data not found at {ECMWF_RAW_PATH}")
    
    df = pd.read_csv(ECMWF_RAW_PATH)
    # Normalize to common schema
    normalized_df = pd.DataFrame({
        'station_id': df['station_code'],
        'temperature_c': df['temp_c'],
        'humidity_percent': df['humidity_pct'],
        'pressure_hpa': df['pressure_hpa'],
        'timestamp': pd.to_datetime(df['observation_time']),
        'source': 'ecmwf'
    })
    normalized_df.to_csv(ECMWF_NORM_PATH, index=False)
    print(f"Normalized ECMWF data saved to {ECMWF_NORM_PATH}")

def normalize_jma():
    """Normalize JMA data into the shared target format."""
    if not JMA_RAW_PATH.exists():
        raise FileNotFoundError(f"Raw JMA data not found at {JMA_RAW_PATH}")
    
    df = pd.read_csv(JMA_RAW_PATH)
    # Normalize to common schema
    normalized_df = pd.DataFrame({
        'station_id': df['id'],
        'temperature_c': df['temperature'],
        'humidity_percent': df['relative_humidity'],
        'pressure_hpa': df['atmospheric_pressure'],
        'timestamp': pd.to_datetime(df['observed_at']),
        'source': 'jma'
    })
    normalized_df.to_csv(JMA_NORM_PATH, index=False)
    print(f"Normalized JMA data saved to {JMA_NORM_PATH}")

def normalize_metoffice():
    """Normalize MetOffice data into the shared target format."""
    if not METOFFICE_RAW_PATH.exists():
        raise FileNotFoundError(f"Raw MetOffice data not found at {METOFFICE_RAW_PATH}")
    
    df = pd.read_csv(METOFFICE_RAW_PATH)
    # Normalize to common schema
    normalized_df = pd.DataFrame({
        'station_id': df['station'],
        'temperature_c': df['temp'],
        'humidity_percent': df['hum'],
        'pressure_hpa': df['pres'],
        'timestamp': pd.to_datetime(df['time']),
        'source': 'metoffice'
    })
    normalized_df.to_csv(METOFFICE_NORM_PATH, index=False)
    print(f"Normalized MetOffice data saved to {METOFFICE_NORM_PATH}")

def normalize_bom():
    """Normalize BOM data into the shared target format."""
    if not BOM_RAW_PATH.exists():
        raise FileNotFoundError(f"Raw BOM data not found at {BOM_RAW_PATH}")
    
    df = pd.read_csv(BOM_RAW_PATH)
    # Normalize to common schema
    normalized_df = pd.DataFrame({
        'station_id': df['station_id'],
        'temperature_c': df['air_temp'],
        'humidity_percent': df['rel_humidity'],
        'pressure_hpa': df['msl_pressure'],
        'timestamp': pd.to_datetime(df['local_time']),
        'source': 'bom'
    })
    normalized_df.to_csv(BOM_NORM_PATH, index=False)
    print(f"Normalized BOM data saved to {BOM_NORM_PATH}")

def merge_climate_data():
    """Merge the normalized climate datasets into one unified output."""
    normalized_files = [
        NOAA_NORM_PATH,
        ECMWF_NORM_PATH,
        JMA_NORM_PATH,
        METOFFICE_NORM_PATH,
        BOM_NORM_PATH
    ]
    
    # Check all normalized files exist
    for file_path in normalized_files:
        if not file_path.exists():
            raise FileNotFoundError(f"Normalized data file not found: {file_path}")
    
    # Read and concatenate all normalized data
    dfs = [pd.read_csv(file_path) for file_path in normalized_files]
    unified_df = pd.concat(dfs, ignore_index=True)
    
    # Save as Parquet
    unified_df.to_parquet(UNIFIED_PATH, index=False)
    print(f"Merged climate data saved to {UNIFIED_PATH}")
    print(f"Total records: {len(unified_df)}")

# Define tasks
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

# Set up dependencies
download_noaa_task >> normalize_noaa_task
download_ecmwf_task >> normalize_ecmwf_task
download_jma_task >> normalize_jma_task
download_metoffice_task >> normalize_metoffice_task
download_bom_task >> normalize_bom_task

normalize_noaa_task >> merge_climate_data_task
normalize_ecmwf_task >> merge_climate_data_task
normalize_jma_task >> merge_climate_data_task
normalize_metoffice_task >> merge_climate_data_task
normalize_bom_task >> merge_climate_data_task