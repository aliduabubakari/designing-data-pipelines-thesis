from __future__ import annotations

import os
import pandas as pd
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator
from airflow.models.dag import DAG

# Default arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

# Base directory for data files
DATA_DIR = "/opt/airflow/data/climate"

def ensure_data_dir():
    """Ensure data directory exists"""
    os.makedirs(DATA_DIR, exist_ok=True)

def download_noaa(**context):
    """Download NOAA weather-station CSV data from FTP"""
    ensure_data_dir()
    # Simulate downloading from FTP
    output_path = os.path.join(DATA_DIR, "noaa_data.csv")
    # Create dummy data for demonstration
    pd.DataFrame({"station_id": [1, 2, 3], "temperature": [20.1, 21.5, 19.8]}).to_csv(output_path, index=False)
    return output_path

def download_ecmwf(**context):
    """Download ECMWF weather-station CSV data from API"""
    ensure_data_dir()
    output_path = os.path.join(DATA_DIR, "ecmwf_data.csv")
    # Create dummy data for demonstration
    pd.DataFrame({"station_id": [4, 5, 6], "temp_c": [22.1, 23.5, 21.8]}).to_csv(output_path, index=False)
    return output_path

def download_jma(**context):
    """Download JMA weather-station CSV data from API"""
    ensure_data_dir()
    output_path = os.path.join(DATA_DIR, "jma_data.csv")
    # Create dummy data for demonstration
    pd.DataFrame({"station": [7, 8, 9], "temp": [18.1, 19.5, 17.8]}).to_csv(output_path, index=False)
    return output_path

def download_metoffice(**context):
    """Download MetOffice weather-station CSV data from API"""
    ensure_data_dir()
    output_path = os.path.join(DATA_DIR, "metoffice_data.csv")
    # Create dummy data for demonstration
    pd.DataFrame({"id": [10, 11, 12], "temperature_c": [24.1, 25.5, 23.8]}).to_csv(output_path, index=False)
    return output_path

def download_bom(**context):
    """Download BOM weather-station CSV data from API"""
    ensure_data_dir()
    output_path = os.path.join(DATA_DIR, "bom_data.csv")
    # Create dummy data for demonstration
    pd.DataFrame({"station_code": [13, 14, 15], "temp": [26.1, 27.5, 25.8]}).to_csv(output_path, index=False)
    return output_path

def normalize_noaa(**context):
    """Normalize NOAA data into the shared target format"""
    input_path = os.path.join(DATA_DIR, "noaa_data.csv")
    output_path = os.path.join(DATA_DIR, "normalized_noaa_data.csv")
    
    # Read and normalize data
    df = pd.read_csv(input_path)
    # Normalize to standard format
    normalized = df.rename(columns={"station_id": "station", "temperature": "temp_c"})
    normalized["source"] = "noaa"
    normalized.to_csv(output_path, index=False)
    return output_path

def normalize_ecmwf(**context):
    """Normalize ECMWF data into the shared target format"""
    input_path = os.path.join(DATA_DIR, "ecmwf_data.csv")
    output_path = os.path.join(DATA_DIR, "normalized_ecmwf_data.csv")
    
    df = pd.read_csv(input_path)
    normalized = df.rename(columns={"station_id": "station", "temp_c": "temp_c"})
    normalized["source"] = "ecmwf"
    normalized.to_csv(output_path, index=False)
    return output_path

def normalize_jma(**context):
    """Normalize JMA data into the shared target format"""
    input_path = os.path.join(DATA_DIR, "jma_data.csv")
    output_path = os.path.join(DATA_DIR, "normalized_jma_data.csv")
    
    df = pd.read_csv(input_path)
    normalized = df.rename(columns={"station": "station", "temp": "temp_c"})
    normalized["source"] = "jma"
    normalized.to_csv(output_path, index=False)
    return output_path

def normalize_metoffice(**context):
    """Normalize MetOffice data into the shared target format"""
    input_path = os.path.join(DATA_DIR, "metoffice_data.csv")
    output_path = os.path.join(DATA_DIR, "normalized_metoffice_data.csv")
    
    df = pd.read_csv(input_path)
    normalized = df.rename(columns={"id": "station", "temperature_c": "temp_c"})
    normalized["source"] = "metoffice"
    normalized.to_csv(output_path, index=False)
    return output_path

def normalize_bom(**context):
    """Normalize BOM data into the shared target format"""
    input_path = os.path.join(DATA_DIR, "bom_data.csv")
    output_path = os.path.join(DATA_DIR, "normalized_bom_data.csv")
    
    df = pd.read_csv(input_path)
    normalized = df.rename(columns={"station_code": "station", "temp": "temp_c"})
    normalized["source"] = "bom"
    normalized.to_csv(output_path, index=False)
    return output_path

def merge_climate_data(**context):
    """Merge the normalized climate datasets into one unified output"""
    # List of all normalized files
    normalized_files = [
        os.path.join(DATA_DIR, "normalized_noaa_data.csv"),
        os.path.join(DATA_DIR, "normalized_ecmwf_data.csv"),
        os.path.join(DATA_DIR, "normalized_jma_data.csv"),
        os.path.join(DATA_DIR, "normalized_metoffice_data.csv"),
        os.path.join(DATA_DIR, "normalized_bom_data.csv")
    ]
    
    # Read and concatenate all normalized data
    all_data = []
    for file_path in normalized_files:
        if os.path.exists(file_path):
            df = pd.read_csv(file_path)
            all_data.append(df)
    
    # Merge all data
    merged_df = pd.concat(all_data, ignore_index=True)
    
    # Save as parquet
    output_path = os.path.join(DATA_DIR, "unified_climate_dataset.parquet")
    merged_df.to_parquet(output_path, index=False)
    return output_path

with DAG(
    dag_id="synthetic_generator_v2__synthetic_fan_out_fan_in_01_climate_data_fusion",
    dag_display_name="climate_data_fusion_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["climate", "batch", "fan-out-fan-in"],
) as dag:
    
    # Download tasks (fan-out)
    download_noaa_task = PythonOperator(
        task_id="download_noaa",
        python_callable=download_noaa,
    )
    
    download_ecmwf_task = PythonOperator(
        task_id="download_ecmwf",
        python_callable=download_ecmwf,
    )
    
    download_jma_task = PythonOperator(
        task_id="download_jma",
        python_callable=download_jma,
    )
    
    download_metoffice_task = PythonOperator(
        task_id="download_metoffice",
        python_callable=download_metoffice,
    )
    
    download_bom_task = PythonOperator(
        task_id="download_bom",
        python_callable=download_bom,
    )
    
    # Normalize tasks (parallel processing)
    normalize_noaa_task = PythonOperator(
        task_id="normalize_noaa",
        python_callable=normalize_noaa,
    )
    
    normalize_ecmwf_task = PythonOperator(
        task_id="normalize_ecmwf",
        python_callable=normalize_ecmwf,
    )
    
    normalize_jma_task = PythonOperator(
        task_id="normalize_jma",
        python_callable=normalize_jma,
    )
    
    normalize_metoffice_task = PythonOperator(
        task_id="normalize_metoffice",
        python_callable=normalize_metoffice,
    )
    
    normalize_bom_task = PythonOperator(
        task_id="normalize_bom",
        python_callable=normalize_bom,
    )
    
    # Merge task (fan-in)
    merge_climate_data_task = PythonOperator(
        task_id="merge_climate_data",
        python_callable=merge_climate_data,
    )
    
    # Set up dependencies
    # Download to normalize dependencies
    download_noaa_task >> normalize_noaa_task
    download_ecmwf_task >> normalize_ecmwf_task
    download_jma_task >> normalize_jma_task
    download_metoffice_task >> normalize_metoffice_task
    download_bom_task >> normalize_bom_task
    
    # All normalize tasks to merge dependency (fan-in)
    [
        normalize_noaa_task,
        normalize_ecmwf_task,
        normalize_jma_task,
        normalize_metoffice_task,
        normalize_bom_task,
    ] >> merge_climate_data_task