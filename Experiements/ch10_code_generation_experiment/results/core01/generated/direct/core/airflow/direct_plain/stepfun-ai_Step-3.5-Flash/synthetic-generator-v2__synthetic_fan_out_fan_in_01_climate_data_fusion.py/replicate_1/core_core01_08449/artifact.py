from datetime import datetime, timedelta
from pathlib import Path
import ftplib
import requests
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

# Configuration
DATA_DIR = Path("/tmp/climate_data")
DATA_DIR.mkdir(parents=True, exist_ok=True)

# File paths
RAW_FILES = {
    "noaa": DATA_DIR / "noaa_data.csv",
    "ecmwf": DATA_DIR / "ecmwf_data.csv",
    "jma": DATA_DIR / "jma_data.csv",
    "metoffice": DATA_DIR / "metoffice_data.csv",
    "bom": DATA_DIR / "bom_data.csv",
}

NORMALIZED_FILES = {
    "noaa": DATA_DIR / "normalized_noaa_data.csv",
    "ecmwf": DATA_DIR / "normalized_ecmwf_data.csv",
    "jma": DATA_DIR / "normalized_jma_data.csv",
    "metoffice": DATA_DIR / "normalized_metoffice_data.csv",
    "bom": DATA_DIR / "normalized_bom_data.csv",
}

MERGED_FILE = DATA_DIR / "unified_climate_dataset.parquet"

# External URLs
URLS = {
    "ecmwf": "https://ecmwf.int/data/stations.csv",
    "jma": "https://jma.go.jp/weather/stations.csv",
    "metoffice": "https://metoffice.gov.uk/data/stations.csv",
    "bom": "https://bom.gov.au/observations/stations.csv",
}

FTP_CONFIG = {
    "host": "ftp.noaa.gov",
    "path": "/weather/stations.csv",
    "username": "anonymous",
    "password": "",
}

default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

def download_noaa():
    """Download NOAA data via FTP."""
    with ftplib.FTP(FTP_CONFIG["host"]) as ftp:
        ftp.login(FTP_CONFIG["username"], FTP_CONFIG["password"])
        with open(RAW_FILES["noaa"], "wb") as f:
            ftp.retrbinary(f"RETR {FTP_CONFIG['path']}", f.write)

def download_ecmwf():
    """Download ECMWF data via HTTP."""
    response = requests.get(URLS["ecmwf"], timeout=30)
    response.raise_for_status()
    with open(RAW_FILES["ecmwf"], "wb") as f:
        f.write(response.content)

def download_jma():
    """Download JMA data via HTTP."""
    response = requests.get(URLS["jma"], timeout=30)
    response.raise_for_status()
    with open(RAW_FILES["jma"], "wb") as f:
        f.write(response.content)

def download_metoffice():
    """Download MetOffice data via HTTP."""
    response = requests.get(URLS["metoffice"], timeout=30)
    response.raise_for_status()
    with open(RAW_FILES["metoffice"], "wb") as f:
        f.write(response.content)

def download_bom():
    """Download BOM data via HTTP."""
    response = requests.get(URLS["bom"], timeout=30)
    response.raise_for_status()
    with open(RAW_FILES["bom"], "wb") as f:
        f.write(response.content)

def normalize_data(source: str):
    """
    Normalize raw data into unified format.
    Expected columns: station_id, name, latitude, longitude, elevation, country, agency
    """
    input_file = RAW_FILES[source]
    output_file = NORMALIZED_FILES[source]
    
    df = pd.read_csv(input_file)
    
    # Standardize column names (example mapping - adjust per actual source format)
    column_mapping = {
        "noaa": {"ID": "station_id", "NAME": "name", "LATITUDE": "latitude", "LONGITUDE": "longitude", "ELEVATION": "elevation"},
        "ecmwf": {"stationIdentifier": "station_id", "name": "name", "latitude": "latitude", "longitude": "longitude"},
        "jma": {"station_no": "station_id", "station_name": "name", "lat": "latitude", "lon": "longitude"},
        "metoffice": {"id": "station_id", "name": "name", "lat": "latitude", "lon": "longitude"},
        "bom": {"stn_num": "station_id", "name": "name", "lat": "latitude", "lon": "longitude"},
    }
    
    df = df.rename(columns=column_mapping.get(source, {}))
    
    # Add required columns with defaults if missing
    required_cols = ["station_id", "name", "latitude", "longitude", "elevation", "country", "agency"]
    for col in required_cols:
        if col not in df.columns:
            if col == "elevation":
                df[col] = 0.0
            elif col == "country":
                df[col] = ""
            elif col == "agency":
                df[col] = source.upper()
            else:
                df[col] = ""
    
    # Ensure numeric types
    for col in ["latitude", "longitude", "elevation"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    
    df = df[required_cols].drop_duplicates(subset=["station_id"])
    df.to_csv(output_file, index=False)

def merge_climate_data():
    """Merge all normalized datasets into unified parquet file."""
    all_dfs = []
    for source in ["noaa", "ecmwf", "jma", "metoffice", "bom"]:
        df = pd.read_csv(NORMALIZED_FILES[source])
        all_dfs.append(df)
    
    merged_df = pd.concat(all_dfs, ignore_index=True)
    
    # Write as parquet with appropriate schema
    table = pa.Table.from_pandas(merged_df)
    pq.write_table(table, MERGED_FILE)

with DAG(
    dag_id="climate_data_fusion_pipeline",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["climate", "fan-out-fan-in"],
    doc_md="""## Climate Data Fusion Pipeline
    Downloads weather station data from 5 agencies, normalizes each, and merges into unified dataset.
    Pattern: Fan-out (parallel downloads) → Fan-in (converge on merge).
    """,
) as dag:

    # Download tasks (fan-out)
    with TaskGroup("downloads") as download_group:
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

    # Normalization tasks (parallel)
    with TaskGroup("normalizations") as normalize_group:
        normalize_noaa_task = PythonOperator(
            task_id="normalize_noaa",
            python_callable=normalize_data,
            op_kwargs={"source": "noaa"},
        )
        normalize_ecmwf_task = PythonOperator(
            task_id="normalize_ecmwf",
            python_callable=normalize_data,
            op_kwargs={"source": "ecmwf"},
        )
        normalize_jma_task = PythonOperator(
            task_id="normalize_jma",
            python_callable=normalize_data,
            op_kwargs={"source": "jma"},
        )
        normalize_metoffice_task = PythonOperator(
            task_id="normalize_metoffice",
            python_callable=normalize_data,
            op_kwargs={"source": "metoffice"},
        )
        normalize_bom_task = PythonOperator(
            task_id="normalize_bom",
            python_callable=normalize_data,
            op_kwargs={"source": "bom"},
        )

    # Merge task (fan-in convergence)
    merge_task = PythonOperator(
        task_id="merge_climate_data",
        python_callable=merge_climate_data,
    )

    # Dependencies
    download_group >> normalize_group >> merge_task