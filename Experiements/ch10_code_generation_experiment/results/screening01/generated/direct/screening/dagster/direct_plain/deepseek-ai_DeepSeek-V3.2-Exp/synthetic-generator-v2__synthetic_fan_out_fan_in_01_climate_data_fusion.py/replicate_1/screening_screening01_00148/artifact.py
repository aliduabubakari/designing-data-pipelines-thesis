import pandas as pd
import requests
from ftplib import FTP
import os
from dagster import op, job, RetryPolicy, get_dagster_logger

logger = get_dagster_logger()

# Retry policy as specified
RETRY_POLICY = RetryPolicy(max_retries=3, delay=300)  # PT5M = 300 seconds

@op(retry_policy=RETRY_POLICY)
def download_noaa():
    """Download NOAA weather-station CSV data."""
    logger.info("Downloading NOAA data")
    # Simulate FTP download
    ftp_url = "ftp://noaa.gov/weather/stations.csv"
    # In reality, use ftplib or similar
    # For demonstration, create a dummy CSV
    data = pd.DataFrame({
        'station_id': ['NOAA001', 'NOAA002'],
        'temperature': [25.5, 22.3],
        'humidity': [65, 70],
        'timestamp': ['2024-01-01 00:00:00', '2024-01-01 01:00:00']
    })
    output_path = "noaa_data.csv"
    data.to_csv(output_path, index=False)
    logger.info(f"Saved NOAA data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def download_ecmwf():
    """Download ECMWF weather-station CSV data."""
    logger.info("Downloading ECMWF data")
    url = "https://ecmwf.int/data/stations.csv"
    # Simulate HTTP request
    # response = requests.get(url)
    # For demonstration, create a dummy CSV
    data = pd.DataFrame({
        'station_id': ['ECMWF001', 'ECMWF002'],
        'temp_c': [18.5, 19.2],
        'humidity_pct': [80, 75],
        'time': ['2024-01-01T00:00:00', '2024-01-01T01:00:00']
    })
    output_path = "ecmwf_data.csv"
    data.to_csv(output_path, index=False)
    logger.info(f"Saved ECMWF data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def download_jma():
    """Download JMA weather-station CSV data."""
    logger.info("Downloading JMA data")
    url = "https://jma.go.jp/weather/stations.csv"
    # Simulate HTTP request
    data = pd.DataFrame({
        'id': ['JMA001', 'JMA002'],
        'temp': [15.5, 16.8],
        'rh': [85, 82],
        'obs_time': ['2024-01-01 00:00', '2024-01-01 01:00']
    })
    output_path = "jma_data.csv"
    data.to_csv(output_path, index=False)
    logger.info(f"Saved JMA data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def download_metoffice():
    """Download MetOffice weather-station CSV data."""
    logger.info("Downloading MetOffice data")
    url = "https://metoffice.gov.uk/data/stations.csv"
    # Simulate HTTP request
    data = pd.DataFrame({
        'station': ['MET001', 'MET002'],
        'temperature': [10.2, 11.5],
        'humidity': [90, 88],
        'datetime': ['2024-01-01 00:00:00', '2024-01-01 01:00:00']
    })
    output_path = "metoffice_data.csv"
    data.to_csv(output_path, index=False)
    logger.info(f"Saved MetOffice data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def download_bom():
    """Download BOM weather-station CSV data."""
    logger.info("Downloading BOM data")
    url = "https://bom.gov.au/observations/stations.csv"
    # Simulate HTTP request
    data = pd.DataFrame({
        'station_code': ['BOM001', 'BOM002'],
        'temp_degc': [30.5, 29.8],
        'rel_humidity': [45, 50],
        'observation_time': ['2024-01-01 00:00', '2024-01-01 01:00']
    })
    output_path = "bom_data.csv"
    data.to_csv(output_path, index=False)
    logger.info(f"Saved BOM data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def normalize_noaa(noaa_data_path):
    """Normalize NOAA data into the shared target format."""
    logger.info("Normalizing NOAA data")
    df = pd.read_csv(noaa_data_path)
    # Normalize to common schema
    normalized = pd.DataFrame({
        'station_id': df['station_id'],
        'temperature_celsius': df['temperature'],
        'humidity_percent': df['humidity'],
        'timestamp': pd.to_datetime(df['timestamp']),
        'source': 'noaa'
    })
    output_path = "normalized_noaa_data.csv"
    normalized.to_csv(output_path, index=False)
    logger.info(f"Saved normalized NOAA data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def normalize_ecmwf(ecmwf_data_path):
    """Normalize ECMWF data into the shared target format."""
    logger.info("Normalizing ECMWF data")
    df = pd.read_csv(ecmwf_data_path)
    normalized = pd.DataFrame({
        'station_id': df['station_id'],
        'temperature_celsius': df['temp_c'],
        'humidity_percent': df['humidity_pct'],
        'timestamp': pd.to_datetime(df['time']),
        'source': 'ecmwf'
    })
    output_path = "normalized_ecmwf_data.csv"
    normalized.to_csv(output_path, index=False)
    logger.info(f"Saved normalized ECMWF data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def normalize_jma(jma_data_path):
    """Normalize JMA data into the shared target format."""
    logger.info("Normalizing JMA data")
    df = pd.read_csv(jma_data_path)
    normalized = pd.DataFrame({
        'station_id': df['id'],
        'temperature_celsius': df['temp'],
        'humidity_percent': df['rh'],
        'timestamp': pd.to_datetime(df['obs_time']),
        'source': 'jma'
    })
    output_path = "normalized_jma_data.csv"
    normalized.to_csv(output_path, index=False)
    logger.info(f"Saved normalized JMA data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def normalize_metoffice(metoffice_data_path):
    """Normalize MetOffice data into the shared target format."""
    logger.info("Normalizing MetOffice data")
    df = pd.read_csv(metoffice_data_path)
    normalized = pd.DataFrame({
        'station_id': df['station'],
        'temperature_celsius': df['temperature'],
        'humidity_percent': df['humidity'],
        'timestamp': pd.to_datetime(df['datetime']),
        'source': 'metoffice'
    })
    output_path = "normalized_metoffice_data.csv"
    normalized.to_csv(output_path, index=False)
    logger.info(f"Saved normalized MetOffice data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def normalize_bom(bom_data_path):
    """Normalize BOM data into the shared target format."""
    logger.info("Normalizing BOM data")
    df = pd.read_csv(bom_data_path)
    normalized = pd.DataFrame({
        'station_id': df['station_code'],
        'temperature_celsius': df['temp_degc'],
        'humidity_percent': df['rel_humidity'],
        'timestamp': pd.to_datetime(df['observation_time']),
        'source': 'bom'
    })
    output_path = "normalized_bom_data.csv"
    normalized.to_csv(output_path, index=False)
    logger.info(f"Saved normalized BOM data to {output_path}")
    return output_path

@op(retry_policy=RETRY_POLICY)
def merge_climate_data(
    normalized_noaa_path,
    normalized_ecmwf_path,
    normalized_jma_path,
    normalized_metoffice_path,
    normalized_bom_path
):
    """Merge the normalized climate datasets into one unified output."""
    logger.info("Merging climate data")
    # Load all normalized datasets
    dfs = []
    for path in [
        normalized_noaa_path,
        normalized_ecmwf_path,
        normalized_jma_path,
        normalized_metoffice_path,
        normalized_bom_path
    ]:
        df = pd.read_csv(path)
        dfs.append(df)
    
    # Concatenate all data
    unified = pd.concat(dfs, ignore_index=True)
    
    # Save as Parquet
    output_path = "unified_climate_dataset.parquet"
    unified.to_parquet(output_path, index=False)
    logger.info(f"Saved unified climate dataset to {output_path}")
    return output_path

@job
def climate_data_fusion_pipeline():
    """Climate Data Fusion Pipeline: Download, normalize, and merge weather data."""
    # Download steps (parallel)
    noaa_data = download_noaa()
    ecmwf_data = download_ecmwf()
    jma_data = download_jma()
    metoffice_data = download_metoffice()
    bom_data = download_bom()
    
    # Normalize steps (each depends on its download)
    normalized_noaa = normalize_noaa(noaa_data)
    normalized_ecmwf = normalize_ecmwf(ecmwf_data)
    normalized_jma = normalize_jma(jma_data)
    normalized_metoffice = normalize_metoffice(metoffice_data)
    normalized_bom = normalize_bom(bom_data)
    
    # Merge step (depends on all normalized outputs)
    merge_climate_data(
        normalized_noaa,
        normalized_ecmwf,
        normalized_jma,
        normalized_metoffice,
        normalized_bom
    )

if __name__ == "__main__":
    # Clean up any existing output files for demo
    for f in [
        "noaa_data.csv", "ecmwf_data.csv", "jma_data.csv", "metoffice_data.csv", "bom_data.csv",
        "normalized_noaa_data.csv", "normalized_ecmwf_data.csv", "normalized_jma_data.csv",
        "normalized_metoffice_data.csv", "normalized_bom_data.csv", "unified_climate_dataset.parquet"
    ]:
        if os.path.exists(f):
            os.remove(f)
    
    # Execute the pipeline
    result = climate_data_fusion_pipeline.execute_in_process()