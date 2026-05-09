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
RAW_PATH = BASE_PATH / "raw"
NORMALIZED_PATH = BASE_PATH / "normalized"
OUTPUT_PATH = BASE_PATH / "output"

# Ensure directories exist
RAW_PATH.mkdir(parents=True, exist_ok=True)
NORMALIZED_PATH.mkdir(parents=True, exist_ok=True)
OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

# URLs from the pipeline description
NOAA_URL = "ftp://noaa.gov/weather/stations.csv"
ECMWF_URL = "https://ecmwf.int/data/stations.csv"
JMA_URL = "https://jma.go.jp/weather/stations.csv"
METOFFICE_URL = "https://metoffice.gov.uk/data/stations.csv"
BOM_URL = "https://bom.gov.au/observations/stations.csv"

# File names
NOAA_RAW_FILE = RAW_PATH / "noaa_data.csv"
ECMWF_RAW_FILE = RAW_PATH / "ecmwf_data.csv"
JMA_RAW_FILE = RAW_PATH / "jma_data.csv"
METOFFICE_RAW_FILE = RAW_PATH / "metoffice_data.csv"
BOM_RAW_FILE = RAW_PATH / "bom_data.csv"

NOAA_NORM_FILE = NORMALIZED_PATH / "normalized_noaa_data.csv"
ECMWF_NORM_FILE = NORMALIZED_PATH / "normalized_ecmwf_data.csv"
JMA_NORM_FILE = NORMALIZED_PATH / "normalized_jma_data.csv"
METOFFICE_NORM_FILE = NORMALIZED_PATH / "normalized_metoffice_data.csv"
BOM_NORM_FILE = NORMALIZED_PATH / "normalized_bom_data.csv"

UNIFIED_FILE = OUTPUT_PATH / "unified_climate_dataset.parquet"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": datetime.timedelta(minutes=5),
}

def download_noaa_func(**kwargs):
    """Download NOAA data from FTP."""
    # In a real scenario, use ftplib for FTP
    # For this example, we'll simulate with a simple file creation
    import pandas as pd
    
    # Create sample data
    data = {
        "station_id": ["NOAA001", "NOAA002", "NOAA003"],
        "temperature": [22.5, 23.1, 21.8],
        "humidity": [65, 70, 68],
        "pressure": [1013, 1012, 1014],
        "timestamp": ["2024-01-01 00:00:00", "2024-01-01 01:00:00", "2024-01-01 02:00:00"]
    }
    df = pd.DataFrame(data)
    df.to_csv(NOAA_RAW_FILE, index=False)
    print(f"Downloaded NOAA data to {NOAA_RAW_FILE}")

def download_ecmwf_func(**kwargs):
    """Download ECMWF data from API."""
    # Simulate API call
    data = {
        "station_id": ["ECMWF001", "ECMWF002"],
        "temp_c": [18.5, 19.2],
        "humidity_pct": [72, 75],
        "pressure_hpa": [1015, 1013],
        "observation_time": ["2024-01-01T00:00:00", "2024-01-01T01:00:00"]
    }
    df = pd.DataFrame(data)
    df.to_csv(ECMWF_RAW_FILE, index=False)
    print(f"Downloaded ECMWF data to {ECMWF_RAW_FILE}")

def download_jma_func(**kwargs):
    """Download JMA data from API."""
    # Simulate API call
    data = {
        "station_code": ["JMA001", "JMA002", "JMA003", "JMA004"],
        "temperature": [15.5, 16.1, 14.8, 15.9],
        "humidity": [80, 82, 78, 81],
        "pressure": [1005, 1006, 1004, 1005],
        "time": ["2024-01-01 00:00", "2024-01-01 01:00", "2024-01-01 02:00", "2024-01-01 03:00"]
    }
    df = pd.DataFrame(data)
    df.to_csv(JMA_RAW_FILE, index=False)
    print(f"Downloaded JMA data to {JMA_RAW_FILE}")

def download_metoffice_func(**kwargs):
    """Download MetOffice data from API."""
    # Simulate API call
    data = {
        "id": ["MET001", "MET002"],
        "temp": [12.5, 13.1],
        "rh": [85, 88],
        "pres": [1020, 1019],
        "obs_time": ["2024-01-01 00:00:00", "2024-01-01 01:00:00"]
    }
    df = pd.DataFrame(data)
    df.to_csv(METOFFICE_RAW_FILE, index=False)
    print(f"Downloaded MetOffice data to {METOFFICE_RAW_FILE}")

def download_bom_func(**kwargs):
    """Download BOM data from API."""
    # Simulate API call
    data = {
        "station": ["BOM001", "BOM002", "BOM003"],
        "air_temp": [25.5, 26.1, 24.8],
        "rel_humidity": [60, 62, 58],
        "msl_pressure": [1010, 1009, 1011],
        "date_time": ["2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z", "2024-01-01T02:00:00Z"]
    }
    df = pd.DataFrame(data)
    df.to_csv(BOM_RAW_FILE, index=False)
    print(f"Downloaded BOM data to {BOM_RAW_FILE}")

def normalize_noaa_func(**kwargs):
    """Normalize NOAA data to common format."""
    df = pd.read_csv(NOAA_RAW_FILE)
    
    # Normalize column names and format
    normalized_df = pd.DataFrame({
        "station_id": df["station_id"],
        "temperature_c": df["temperature"],
        "humidity_percent": df["humidity"],
        "pressure_hpa": df["pressure"],
        "timestamp": pd.to_datetime(df["timestamp"]),
        "source": "noaa"
    })
    
    normalized_df.to_csv(NOAA_NORM_FILE, index=False)
    print(f"Normalized NOAA data to {NOAA_NORM_FILE}")

def normalize_ecmwf_func(**kwargs):
    """Normalize ECMWF data to common format."""
    df = pd.read_csv(ECMWF_RAW_FILE)
    
    normalized_df = pd.DataFrame({
        "station_id": df["station_id"],
        "temperature_c": df["temp_c"],
        "humidity_percent": df["humidity_pct"],
        "pressure_hpa": df["pressure_hpa"],
        "timestamp": pd.to_datetime(df["observation_time"]),
        "source": "ecmwf"
    })
    
    normalized_df.to_csv(ECMWF_NORM_FILE, index=False)
    print(f"Normalized ECMWF data to {ECMWF_NORM_FILE}")

def normalize_jma_func(**kwargs):
    """Normalize JMA data to common format."""
    df = pd.read_csv(JMA_RAW_FILE)
    
    normalized_df = pd.DataFrame({
        "station_id": df["station_code"],
        "temperature_c": df["temperature"],
        "humidity_percent": df["humidity"],
        "pressure_hpa": df["pressure"],
        "timestamp": pd.to_datetime(df["time"]),
        "source": "jma"
    })
    
    normalized_df.to_csv(JMA_NORM_FILE, index=False)
    print(f"Normalized JMA data to {JMA_NORM_FILE}")

def normalize_metoffice_func(**kwargs):
    """Normalize MetOffice data to common format."""
    df = pd.read_csv(METOFFICE_RAW_FILE)
    
    normalized_df = pd.DataFrame({
        "station_id": df["id"],
        "temperature_c": df["temp"],
        "humidity_percent": df["rh"],
        "pressure_hpa": df["pres"],
        "timestamp": pd.to_datetime(df["obs_time"]),
        "source": "metoffice"
    })
    
    normalized_df.to_csv(METOFFICE_NORM_FILE, index=False)
    print(f"Normalized MetOffice data to {METOFFICE_NORM_FILE}")

def normalize_bom_func(**kwargs):
    """Normalize BOM data to common format."""
    df = pd.read_csv(BOM_RAW_FILE)
    
    normalized_df = pd.DataFrame({
        "station_id": df["station"],
        "temperature_c": df["air_temp"],
        "humidity_percent": df["rel_humidity"],
        "pressure_hpa": df["msl_pressure"],
        "timestamp": pd.to_datetime(df["date_time"]),
        "source": "bom"
    })
    
    normalized_df.to_csv(BOM_NORM_FILE, index=False)
    print(f"Normalized BOM data to {BOM_NORM_FILE}")

def merge_climate_data_func(**kwargs):
    """Merge all normalized datasets into unified output."""
    # Read all normalized files
    files = [
        NOAA_NORM_FILE,
        ECMWF_NORM_FILE,
        JMA_NORM_FILE,
        METOFFICE_NORM_FILE,
        BOM_NORM_FILE
    ]
    
    dataframes = []
    for file_path in files:
        if file_path.exists():
            df = pd.read_csv(file_path)
            dataframes.append(df)
        else:
            print(f"Warning: File {file_path} not found")
    
    if not dataframes:
        raise ValueError("No normalized data files found")
    
    # Concatenate all data
    unified_df = pd.concat(dataframes, ignore_index=True)
    
    # Save as Parquet
    unified_df.to_parquet(UNIFIED_FILE, index=False)
    print(f"Merged climate data saved to {UNIFIED_FILE}")
    print(f"Total records: {len(unified_df)}")
    print(f"Sources: {unified_df['source'].unique().tolist()}")

with DAG(
    dag_id="climate_data_fusion_pipeline",
    default_args=default_args,
    description="Download weather-station data from five meteorological agencies, normalize each source independently, and merge into unified dataset",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["climate", "data_fusion", "fan_out_fan_in"],
) as dag:
    
    # Download tasks
    download_noaa = PythonOperator(
        task_id="download_noaa",
        python_callable=download_noaa_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    download_ecmwf = PythonOperator(
        task_id="download_ecmwf",
        python_callable=download_ecmwf_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    download_jma = PythonOperator(
        task_id="download_jma",
        python_callable=download_jma_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    download_metoffice = PythonOperator(
        task_id="download_metoffice",
        python_callable=download_metoffice_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    download_bom = PythonOperator(
        task_id="download_bom",
        python_callable=download_bom_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Normalization tasks
    normalize_noaa = PythonOperator(
        task_id="normalize_noaa",
        python_callable=normalize_noaa_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    normalize_ecmwf = PythonOperator(
        task_id="normalize_ecmwf",
        python_callable=normalize_ecmwf_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    normalize_jma = PythonOperator(
        task_id="normalize_jma",
        python_callable=normalize_jma_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    normalize_metoffice = PythonOperator(
        task_id="normalize_metoffice",
        python_callable=normalize_metoffice_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    normalize_bom = PythonOperator(
        task_id="normalize_bom",
        python_callable=normalize_bom_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Merge task
    merge_climate_data = PythonOperator(
        task_id="merge_climate_data",
        python_callable=merge_climate_data_func,
        retries=3,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    # Set up dependencies
    download_noaa >> normalize_noaa
    download_ecmwf >> normalize_ecmwf
    download_jma >> normalize_jma
    download_metoffice >> normalize_metoffice
    download_bom >> normalize_bom
    
    # All normalization tasks must complete before merge
    normalize_noaa >> merge_climate_data
    normalize_ecmwf >> merge_climate_data
    normalize_jma >> merge_climate_data
    normalize_metoffice >> merge_climate_data
    normalize_bom >> merge_climate_data