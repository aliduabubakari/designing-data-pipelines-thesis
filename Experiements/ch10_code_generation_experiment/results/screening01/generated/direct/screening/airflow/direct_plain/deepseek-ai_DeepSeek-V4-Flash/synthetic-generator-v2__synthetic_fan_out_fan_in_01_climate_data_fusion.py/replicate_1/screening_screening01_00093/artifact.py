"""
Climate Data Fusion Pipeline

Downloads weather-station data from five meteorological agencies,
normalizes each source independently, and merges the normalized outputs
into one unified climate dataset.
"""

from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for all tasks
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

# Data directory for storing intermediate files
DATA_DIR = Path("/tmp/climate_data")
DATA_DIR.mkdir(parents=True, exist_ok=True)

# Source URLs for weather data
SOURCE_URLS = {
    "noaa": "ftp://noaa.gov/weather/stations.csv",
    "ecmwf": "https://ecmwf.int/data/stations.csv",
    "jma": "https://jma.go.jp/weather/stations.csv",
    "metoffice": "https://metoffice.gov.uk/data/stations.csv",
    "bom": "https://bom.gov.au/observations/stations.csv",
}

# Output file paths
RAW_FILES = {key: str(DATA_DIR / f"{key}_data.csv") for key in SOURCE_URLS}
NORMALIZED_FILES = {key: str(DATA_DIR / f"normalized_{key}_data.csv") for key in SOURCE_URLS}
MERGED_OUTPUT = str(DATA_DIR / "unified_climate_dataset.parquet")


def download_data(source_key: str, **context) -> None:
    """
    Download weather-station CSV data from the specified source.

    Args:
        source_key: Key identifying the data source (e.g., 'noaa', 'ecmwf')
    """
    url = SOURCE_URLS[source_key]
    output_path = RAW_FILES[source_key]

    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, "wb") as f:
            f.write(response.content)
    except requests.RequestException as e:
        raise RuntimeError(f"Failed to download data from {url}: {e}")


def normalize_data(source_key: str, **context) -> None:
    """
    Normalize raw weather data into the shared target format.

    The normalization process:
    1. Reads the raw CSV file
    2. Standardizes column names to lowercase
    3. Adds a source identifier column
    4. Converts date columns to datetime format
    5. Handles missing values
    6. Writes the normalized data to a new CSV file

    Args:
        source_key: Key identifying the data source
    """
    input_path = RAW_FILES[source_key]
    output_path = NORMALIZED_FILES[source_key]

    try:
        df = pd.read_csv(input_path)

        # Standardize column names to lowercase
        df.columns = [col.lower().strip() for col in df.columns]

        # Add source identifier
        df["data_source"] = source_key

        # Convert date columns if present
        date_columns = [col for col in df.columns if "date" in col or "timestamp" in col]
        for col in date_columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

        # Handle missing values by forward filling
        df = df.fillna(method="ffill").fillna(method="bfill")

        # Ensure all columns are properly typed
        for col in df.select_dtypes(include=["object"]).columns:
            df[col] = df[col].astype(str)

        df.to_csv(output_path, index=False)

    except Exception as e:
        raise RuntimeError(f"Failed to normalize data for {source_key}: {e}")


def merge_climate_data(**context) -> None:
    """
    Merge all normalized climate datasets into one unified output.

    Reads all normalized CSV files, concatenates them, and writes
    the result as a Parquet file for efficient storage and querying.
    """
    data_frames = []

    for source_key in SOURCE_URLS:
        normalized_path = NORMALIZED_FILES[source_key]
        try:
            df = pd.read_csv(normalized_path)
            data_frames.append(df)
        except FileNotFoundError:
            raise RuntimeError(f"Normalized data file not found: {normalized_path}")
        except Exception as e:
            raise RuntimeError(f"Failed to read normalized data for {source_key}: {e}")

    if not data_frames:
        raise RuntimeError("No normalized data files found to merge")

    # Concatenate all data frames
    merged_df = pd.concat(data_frames, ignore_index=True)

    # Sort by date if available
    date_columns = [col for col in merged_df.columns if "date" in col or "timestamp" in col]
    if date_columns:
        merged_df = merged_df.sort_values(by=date_columns[0])

    # Remove duplicates if any
    merged_df = merged_df.drop_duplicates()

    # Write to Parquet format
    merged_df.to_parquet(MERGED_OUTPUT, index=False)


# Create the DAG
with DAG(
    dag_id="climate_data_fusion_pipeline",
    default_args=default_args,
    description="Download, normalize, and merge climate data from multiple sources",
    schedule_interval="@daily",
    catchup=False,
    tags=["climate", "data-fusion", "fan-out-fan-in"],
) as dag:

    # Download tasks for each source
    download_noaa = PythonOperator(
        task_id="download_noaa",
        python_callable=download_data,
        op_kwargs={"source_key": "noaa"},
        provide_context=True,
    )

    download_ecmwf = PythonOperator(
        task_id="download_ecmwf",
        python_callable=download_data,
        op_kwargs={"source_key": "ecmwf"},
        provide_context=True,
    )

    download_jma = PythonOperator(
        task_id="download_jma",
        python_callable=download_data,
        op_kwargs={"source_key": "jma"},
        provide_context=True,
    )

    download_metoffice = PythonOperator(
        task_id="download_metoffice",
        python_callable=download_data,
        op_kwargs={"source_key": "metoffice"},
        provide_context=True,
    )

    download_bom = PythonOperator(
        task_id="download_bom",
        python_callable=download_data,
        op_kwargs={"source_key": "bom"},
        provide_context=True,
    )

    # Normalize tasks for each source
    normalize_noaa = PythonOperator(
        task_id="normalize_noaa",
        python_callable=normalize_data,
        op_kwargs={"source_key": "noaa"},
        provide_context=True,
    )

    normalize_ecmwf = PythonOperator(
        task_id="normalize_ecmwf",
        python_callable=normalize_data,
        op_kwargs={"source_key": "ecmwf"},
        provide_context=True,
    )

    normalize_jma = PythonOperator(
        task_id="normalize_jma",
        python_callable=normalize_data,
        op_kwargs={"source_key": "jma"},
        provide_context=True,
    )

    normalize_metoffice = PythonOperator(
        task_id="normalize_metoffice",
        python_callable=normalize_data,
        op_kwargs={"source_key": "metoffice"},
        provide_context=True,
    )

    normalize_bom = PythonOperator(
        task_id="normalize_bom",
        python_callable=normalize_data,
        op_kwargs={"source_key": "bom"},
        provide_context=True,
    )

    # Merge task
    merge_climate_data = PythonOperator(
        task_id="merge_climate_data",
        python_callable=merge_climate_data,
        provide_context=True,
    )

    # Define task dependencies
    # Download tasks run in parallel (fan-out)
    # Each normalize task depends on its corresponding download task
    # Merge task depends on all normalize tasks (fan-in)

    download_noaa >> normalize_noaa
    download_ecmwf >> normalize_ecmwf
    download_jma >> normalize_jma
    download_metoffice >> normalize_metoffice
    download_bom >> normalize_bom

    [normalize_noaa, normalize_ecmwf, normalize_jma, normalize_metoffice, normalize_bom] >> merge_climate_data