from dagster import (
    op,
    job,
    Out,
    In,
    RetryPolicy,
    OpExecutionContext,
)
import requests
import pandas as pd
import os
from typing import List
import time

# Download operations
@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),  # 5 minutes = 300 seconds
    out=Out(str),
)
def download_noaa(context: OpExecutionContext) -> str:
    """Download NOAA weather-station CSV data."""
    # Using HTTP request for NOAA data
    url = "https://noaa.gov/weather/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    
    filename = "noaa_data.csv"
    with open(filename, "w") as f:
        f.write(response.text)
    
    context.log.info(f"Downloaded NOAA data to {filename}")
    return filename


@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def download_ecmwf(context: OpExecutionContext) -> str:
    """Download ECMWF weather-station CSV data."""
    url = "https://ecmwf.int/data/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    
    filename = "ecmwf_data.csv"
    with open(filename, "w") as f:
        f.write(response.text)
    
    context.log.info(f"Downloaded ECMWF data to {filename}")
    return filename


@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def download_jma(context: OpExecutionContext) -> str:
    """Download JMA weather-station CSV data."""
    url = "https://jma.go.jp/weather/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    
    filename = "jma_data.csv"
    with open(filename, "w") as f:
        f.write(response.text)
    
    context.log.info(f"Downloaded JMA data to {filename}")
    return filename


@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def download_metoffice(context: OpExecutionContext) -> str:
    """Download MetOffice weather-station CSV data."""
    url = "https://metoffice.gov.uk/data/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    
    filename = "metoffice_data.csv"
    with open(filename, "w") as f:
        f.write(response.text)
    
    context.log.info(f"Downloaded MetOffice data to {filename}")
    return filename


@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def download_bom(context: OpExecutionContext) -> str:
    """Download BOM weather-station CSV data."""
    url = "https://bom.gov.au/observations/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    
    filename = "bom_data.csv"
    with open(filename, "w") as f:
        f.write(response.text)
    
    context.log.info(f"Downloaded BOM data to {filename}")
    return filename


# Normalization operations
@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def normalize_noaa(context: OpExecutionContext, noaa_data: str) -> str:
    """Normalize NOAA data into the shared target format."""
    # Read the raw data
    df = pd.read_csv(noaa_data)
    
    # Normalize columns to standard format
    # Assuming standard weather station columns: station_id, latitude, longitude, temperature, humidity, timestamp
    normalized_df = df.rename(columns={
        'id': 'station_id',
        'lat': 'latitude',
        'lon': 'longitude',
        'temp': 'temperature',
        'hum': 'humidity',
        'time': 'timestamp'
    })
    
    # Ensure required columns exist
    required_columns = ['station_id', 'latitude', 'longitude', 'temperature', 'humidity', 'timestamp']
    for col in required_columns:
        if col not in normalized_df.columns:
            normalized_df[col] = None
    
    # Add source column
    normalized_df['source'] = 'NOAA'
    
    # Save normalized data
    output_filename = "normalized_noaa_data.csv"
    normalized_df.to_csv(output_filename, index=False)
    
    context.log.info(f"Normalized NOAA data saved to {output_filename}")
    return output_filename


@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def normalize_ecmwf(context: OpExecutionContext, ecmwf_data: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    df = pd.read_csv(ecmwf_data)
    
    # Normalize columns to standard format
    normalized_df = df.rename(columns={
        'station': 'station_id',
        'lat': 'latitude',
        'lon': 'longitude',
        'temp': 'temperature',
        'hum': 'humidity',
        'time': 'timestamp'
    })
    
    # Ensure required columns exist
    required_columns = ['station_id', 'latitude', 'longitude', 'temperature', 'humidity', 'timestamp']
    for col in required_columns:
        if col not in normalized_df.columns:
            normalized_df[col] = None
    
    # Add source column
    normalized_df['source'] = 'ECMWF'
    
    # Save normalized data
    output_filename = "normalized_ecmwf_data.csv"
    normalized_df.to_csv(output_filename, index=False)
    
    context.log.info(f"Normalized ECMWF data saved to {output_filename}")
    return output_filename


@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def normalize_jma(context: OpExecutionContext, jma_data: str) -> str:
    """Normalize JMA data into the shared target format."""
    df = pd.read_csv(jma_data)
    
    # Normalize columns to standard format
    normalized_df = df.rename(columns={
        'station_id': 'station_id',
        'latitude': 'latitude',
        'longitude': 'longitude',
        'temperature': 'temperature',
        'humidity': 'humidity',
        'timestamp': 'timestamp'
    })
    
    # Ensure required columns exist
    required_columns = ['station_id', 'latitude', 'longitude', 'temperature', 'humidity', 'timestamp']
    for col in required_columns:
        if col not in normalized_df.columns:
            normalized_df[col] = None
    
    # Add source column
    normalized_df['source'] = 'JMA'
    
    # Save normalized data
    output_filename = "normalized_jma_data.csv"
    normalized_df.to_csv(output_filename, index=False)
    
    context.log.info(f"Normalized JMA data saved to {output_filename}")
    return output_filename


@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def normalize_metoffice(context: OpExecutionContext, metoffice_data: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    df = pd.read_csv(metoffice_data)
    
    # Normalize columns to standard format
    normalized_df = df.rename(columns={
        'station': 'station_id',
        'lat': 'latitude',
        'lon': 'longitude',
        'temp': 'temperature',
        'hum': 'humidity',
        'time': 'timestamp'
    })
    
    # Ensure required columns exist
    required_columns = ['station_id', 'latitude', 'longitude', 'temperature', 'humidity', 'timestamp']
    for col in required_columns:
        if col not in normalized_df.columns:
            normalized_df[col] = None
    
    # Add source column
    normalized_df['source'] = 'MetOffice'
    
    # Save normalized data
    output_filename = "normalized_metoffice_data.csv"
    normalized_df.to_csv(output_filename, index=False)
    
    context.log.info(f"Normalized MetOffice data saved to {output_filename}")
    return output_filename


@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def normalize_bom(context: OpExecutionContext, bom_data: str) -> str:
    """Normalize BOM data into the shared target format."""
    df = pd.read_csv(bom_data)
    
    # Normalize columns to standard format
    normalized_df = df.rename(columns={
        'station': 'station_id',
        'lat': 'latitude',
        'lon': 'longitude',
        'temp': 'temperature',
        'hum': 'humidity',
        'time': 'timestamp'
    })
    
    # Ensure required columns exist
    required_columns = ['station_id', 'latitude', 'longitude', 'temperature', 'humidity', 'timestamp']
    for col in required_columns:
        if col not in normalized_df.columns:
            normalized_df[col] = None
    
    # Add source column
    normalized_df['source'] = 'BOM'
    
    # Save normalized data
    output_filename = "normalized_bom_data.csv"
    normalized_df.to_csv(output_filename, index=False)
    
    context.log.info(f"Normalized BOM data saved to {output_filename}")
    return output_filename


# Merge operation
@op(
    retry_policy=RetryPolicy(max_retries=3, delay=300),
    out=Out(str),
)
def merge_climate_data(
    context: OpExecutionContext,
    normalized_noaa: str,
    normalized_ecmwf: str,
    normalized_jma: str,
    normalized_metoffice: str,
    normalized_bom: str,
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    # Read all normalized datasets
    dfs = []
    for file_path in [normalized_noaa, normalized_ecmwf, normalized_jma, normalized_metoffice, normalized_bom]:
        if os.path.exists(file_path):
            df = pd.read_csv(file_path)
            dfs.append(df)
            context.log.info(f"Loaded {len(df)} records from {file_path}")
        else:
            context.log.warning(f"File {file_path} does not exist")
    
    # Concatenate all dataframes
    if dfs:
        unified_df = pd.concat(dfs, ignore_index=True)
        
        # Sort by timestamp and station_id
        if 'timestamp' in unified_df.columns and 'station_id' in unified_df.columns:
            unified_df = unified_df.sort_values(['timestamp', 'station_id'])
        
        # Save as parquet
        output_filename = "unified_climate_dataset.parquet"
        unified_df.to_parquet(output_filename, index=False)
        
        context.log.info(f"Merged {len(unified_df)} total records into {output_filename}")
        return output_filename
    else:
        raise ValueError("No normalized data files found to merge")


# Define the job with fan-out/fan-in pattern
@job(name="climate_data_fusion_pipeline")
def climate_data_fusion_job():
    # Fan-out: Download data from all sources in parallel
    noaa_data = download_noaa()
    ecmwf_data = download_ecmwf()
    jma_data = download_jma()
    metoffice_data = download_metoffice()
    bom_data = download_bom()
    
    # Normalize each source independently
    normalized_noaa = normalize_noaa(noaa_data)
    normalized_ecmwf = normalize_ecmwf(ecmwf_data)
    normalized_jma = normalize_jma(jma_data)
    normalized_metoffice = normalize_metoffice(metoffice_data)
    normalized_bom = normalize_bom(bom_data)
    
    # Fan-in: Merge all normalized data
    merge_climate_data(
        normalized_noaa=normalized_noaa,
        normalized_ecmwf=normalized_ecmwf,
        normalized_jma=normalized_jma,
        normalized_metoffice=normalized_metoffice,
        normalized_bom=normalized_bom,
    )


if __name__ == "__main__":
    climate_data_fusion_job.execute_in_process()