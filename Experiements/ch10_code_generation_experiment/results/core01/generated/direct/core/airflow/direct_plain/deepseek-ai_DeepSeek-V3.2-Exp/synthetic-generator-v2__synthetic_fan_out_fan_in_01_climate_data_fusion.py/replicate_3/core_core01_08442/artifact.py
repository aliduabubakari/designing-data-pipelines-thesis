import datetime
import os
from pathlib import Path

import pandas as pd
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_go

# Define file paths
BASE_PATH = Path("/tmp/climate_data")
RAW_DATA_PATH = BASE_PATH / "raw"
NORMALIZED_DATA_PATH = BASE_PATH / "normalized"
OUTPUT_PATH = BASE_PATH / "output"

# Ensure directories exist
RAW_DATA_PATH.mkdir(parents=True, exist_ok=True)
NORMALIZED_DATA_PATH.mkdir(parents=True, exist_ok=True)
OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

# Define file names
NOAA_RAW_FILE = RAW_DATA_PATH / "noaa_data.csv"
ECMWF_RAW_FILE = RAW_DATA_PATH / "ecmwf_data.csv"
JMA_RAW_FILE = RAW_DATA_PATH / "jma_data.csv"
METOFFICE_RAW_FILE = RAW_DATA_PATH / "metoffice_data.csv"
BOM_RAW_FILE = RAW_DATA_PATH / "bom_data.csv"

NOAA_NORMALIZED_FILE = NORMALIZED_DATA_PATH / "normalized_noaa_data.csv"
ECMWF_NORMALIZED_FILE = NORMALIZED_DATA_PATH / "normalized_ecmwf_data.csv"
JMA_NORMALIZED_FILE = NORMALIZED_DATA_PATH / "normalized_jma_data.csv"
METOFFICE_NORMALIZED_FILE = NORMALIZED_DATA_PATH / "normalized_metoffice_data.csv"
BOM_NORMALIZED_FILE = NORMALIZED_DATA_PATH / "normalized_bom_data.csv"

UNIFIED_OUTPUT_FILE = OUTPUT_PATH / "unified_climate_dataset.parquet"

# Download functions
def download_noaa():
    """Download NOAA data from FTP."""
    # In a real implementation, use ftplib for FTP
    # For demonstration, we'll create a sample CSV
    data = {
        'station_id': ['NOAA001', 'NOAA002', 'NOAA003'],
        'timestamp': ['2024-01-01 00:00:00', '2024-01-01 01:00:00', '2024-01-01 02:00:00'],
        'temperature_c': [15.5, 16.2, 14.8],
        'humidity_percent': [65, 68, 62],
        'pressure_hpa': [1013.2, 1012.8, 1013.5]
    }
    df = pd.DataFrame(data)
    df.to_csv(NOAA_RAW_FILE, index=False)
    print(f"Downloaded NOAA data to {NOAA_RAW_FILE}")

def download_ecmwf():
    """Download ECMWF data from API."""
    # In a real implementation, use requests with proper authentication
    # For demonstration, we'll create a sample CSV
    data = {
        'station': ['ECMWF_A', 'ECMWF_B'],
        'time': ['2024-01-01T00:00:00', '2024-01-01T01:00:00'],
        'temp': [12.3, 11.8],
        'humidity': [70, 72],
        'pressure': [1015.0, 1014.5]
    }
    df = pd.DataFrame(data)
    df.to_csv(ECMWF_RAW_FILE, index=False)
    print(f"Downloaded ECMWF data to {ECMWF_RAW_FILE}")

def download_jma():
    """Download JMA data from API."""
    # In a real implementation, use requests with proper authentication
    data = {
        'id': ['JMA_001', 'JMA_002'],
        'datetime': ['2024-01-01 00:00', '2024-01-01 01:00'],
        'temp_c': [8.5, 8.2],
        'humidity': [75, 76],
        'pressure_mb': [1010.2, 1010.5]
    }
    df = pd.DataFrame(data)
    df.to_csv(JMA_RAW_FILE, index=False)
    print(f"Downloaded JMA data to {JMA_RAW_FILE}")

def download_metoffice():
    """Download MetOffice data from API."""
    data = {
        'station_code': ['MET_UK01', 'MET_UK02'],
        'observation_time': ['2024-01-01 00:00:00', '2024-01-01 01:00:00'],
        'temperature': [7.2, 7.0],
        'relative_humidity': [80, 82],
        'air_pressure': [1008.5, 1008.2]
    }
    df = pd.DataFrame(data)
    df.to_csv(METOFFICE_RAW_FILE, index=False)
    print(f"Downloaded MetOffice data to {METOFFICE_RAW_FILE}")

def download_bom():
    """Download BOM data from API."""
    data = {
        'station': ['BOM_NSW001', 'BOM_VIC001'],
        'time_utc': ['2024-01-01 00:00:00', '2024-01-01 01:00:00'],
        'air_temp': [22.5, 22.0],
        'rh': [60, 62],
        'mslp': [1012.0, 1011.8]
    }
    df = pd.DataFrame(data)
    df.to_csv(BOM_RAW_FILE, index=False)
    print(f"Downloaded BOM data to {BOM_RAW_FILE}")

# Normalization functions
def normalize_noaa():
    """Normalize NOAA data to common format."""
    df = pd.read_csv(NOAA_RAW_FILE)
    # Normalize column names and format
    normalized_df = pd.DataFrame({
        'station_id': df['station_id'],
        'timestamp': pd.to_datetime(df['timestamp']),
        'temperature_c': df['temperature_c'],
        'humidity_percent': df['humidity_percent'],
        'pressure_hpa': df['pressure_hpa'],
        'source': 'noaa'
    })
    normalized_df.to_csv(NOAA_NORMALIZED_FILE, index=False)
    print(f"Normalized NOAA data saved to {NOAA_NORMALIZED_FILE}")

def normalize_ecmwf():
    """Normalize ECMWF data to common format."""
    df = pd.read_csv(ECMWF_RAW_FILE)
    normalized_df = pd.DataFrame({
        'station_id': df['station'],
        'timestamp': pd.to_datetime(df['time']),
        'temperature_c': df['temp'],
        'humidity_percent': df['humidity'],
        'pressure_hpa': df['pressure'],
        'source': 'ecmwf'
    })
    normalized_df.to_csv(ECMWF_NORMALIZED_FILE, index=False)
    print(f"Normalized ECMWF data saved to {ECMWF_NORMALIZED_FILE}")

def normalize_jma():
    """Normalize JMA data to common format."""
    df = pd.read_csv(JMA_RAW_FILE)
    normalized_df = pd.DataFrame({
        'station_id': df['id'],
        'timestamp': pd.to_datetime(df['datetime']),
        'temperature_c': df['temp_c'],
        'humidity_percent': df['humidity'],
        'pressure_hpa': df['pressure_mb'],
        'source': 'jma'
    })
    normalized_df.to_csv(JMA_NORMALIZED_FILE, index=False)
    print(f"Normalized JMA data saved to {JMA_NORMALIZED_FILE}")

def normalize_metoffice():
    """Normalize MetOffice data to common format."""
    df = pd.read_csv(METOFFICE_RAW_FILE)
    normalized_df = pd.DataFrame({
        'station_id': df['station_code'],
        'timestamp': pd.to_datetime(df['observation_time']),
        'temperature_c': df['temperature'],
        'humidity_percent': df['relative_humidity'],
        'pressure_hpa': df['air_pressure'],
        'source': 'metoffice'
    })
    normalized_df.to_csv(METOFFICE_NORMALIZED_FILE, index=False)
    print(f"Normalized MetOffice data saved to {METOFFICE_NORMALIZED_FILE}")

def normalize_bom():
    """Normalize BOM data to common format."""
    df = pd.read_csv(BOM_RAW_FILE)
    normalized_df = pd.DataFrame({
        'station_id': df['station'],
        'timestamp': pd.to_datetime(df['time_utc']),
        'temperature_c': df['air_temp'],
        'humidity_percent': df['rh'],
        'pressure_hpa': df['mslp'],
        'source': 'bom'
    })
    normalized_df.to_csv(BOM_NORMALIZED_FILE, index=False)
    print(f"Normalized BOM data saved to {BOM_NORMALIZED_FILE}")

def merge_climate_data():
    """Merge all normalized datasets into unified output."""
    files = [
        NOAA_NORMALIZED_FILE,
        ECMWF_NORMALIZED_FILE,
        JMA_NORMALIZED_FILE,
        METOFFICE_NORMALIZED_FILE,
        BOM_NORMALIZED_FILE
    ]
    
    dataframes = []
    for file in files:
        if file.exists():
            df = pd.read_csv(file)
            dataframes.append(df)
        else:
            print(f"Warning: File {file} not found")
    
    if dataframes:
        merged_df = pd.concat(dataframes, ignore_index=True)
        merged_df.to_parquet(UNIFIED_OUTPUT_FILE, index=False)
        print(f"Merged climate data saved to {UNIFIED_OUTPUT_FILE}")
        print(f"Total records: {len(merged_df)}")
    else:
        print("No data to merge")

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': datetime.timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download weather-station data from five meteorological agencies, normalize each source independently, and merge into unified dataset',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['climate', 'data_fusion', 'fan_out_fan_in'],
) as dag:
    
    # Download tasks
    download_noaa_task = PythonOperator(
        task_id='download_noaa',
        python_callable=download_noaa,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    download_ecmwf_task = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_ecmwf,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    download_jma_task = PythonOperator(
        task_id='download_jma',
        python_callable=download_jma,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    download_metoffice_task = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_metoffice,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    download_bom_task = PythonOperator(
        task_id='download_bom',
        python_callable=download_bom,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Normalization tasks
    normalize_noaa_task = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_noaa,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    normalize_ecmwf_task = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_ecmwf,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    normalize_jma_task = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_jma,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    normalize_metoffice_task = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_metoffice,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    normalize_bom_task = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_bom,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Merge task
    merge_climate_data_task = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Define dependencies
    download_noaa_task >> normalize_noaa_task
    download_ecmwf_task >> normalize_ecmwf_task
    download_jma_task >> normalize_jma_task
    download_metoffice_task >> normalize_metoffice_task
    download_bom_task >> normalize_bom_task
    
    # All normalization tasks must complete before merge
    normalize_noaa_task >> merge_climate_data_task
    normalize_ecmwf_task >> merge_climate_data_task
    normalize_jma_task >> merge_climate_data_task
    normalize_metoffice_task >> merge_climate_data_task
    normalize_bom_task >> merge_climate_data_task