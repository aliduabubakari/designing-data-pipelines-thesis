from dagster import op, job, RetryPolicy
import requests
import pandas as pd
import ftplib
import tempfile
import os

# Retry policy as specified
retry_policy = RetryPolicy(max_retries=3, delay=300)  # PT5M = 300 seconds

@op(retry_policy=retry_policy)
def download_noaa():
    """Download NOAA weather-station CSV data from FTP."""
    ftp_url = "ftp://noaa.gov/weather/stations.csv"
    local_path = "noaa_data.csv"
    # Minimal FTP download implementation
    with ftplib.FTP("noaa.gov") as ftp:
        ftp.login()
        with open(local_path, 'wb') as f:
            ftp.retrbinary('RETR weather/stations.csv', f.write)
    return local_path

@op(retry_policy=retry_policy)
def download_ecmwf():
    """Download ECMWF weather-station CSV data from API."""
    url = "https://ecmwf.int/data/stations.csv"
    local_path = "ecmwf_data.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)
    return local_path

@op(retry_policy=retry_policy)
def download_jma():
    """Download JMA weather-station CSV data from API."""
    url = "https://jma.go.jp/weather/stations.csv"
    local_path = "jma_data.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)
    return local_path

@op(retry_policy=retry_policy)
def download_metoffice():
    """Download MetOffice weather-station CSV data from API."""
    url = "https://metoffice.gov.uk/data/stations.csv"
    local_path = "metoffice_data.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)
    return local_path

@op(retry_policy=retry_policy)
def download_bom():
    """Download BOM weather-station CSV data from API."""
    url = "https://bom.gov.au/observations/stations.csv"
    local_path = "bom_data.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open(local_path, 'wb') as f:
        f.write(response.content)
    return local_path

@op(retry_policy=retry_policy)
def normalize_noaa(noaa_data_path):
    """Normalize NOAA data into shared target format."""
    df = pd.read_csv(noaa_data_path)
    # Placeholder normalization logic - would be specific to actual data format
    normalized_path = "normalized_noaa_data.csv"
    df.to_csv(normalized_path, index=False)
    return normalized_path

@op(retry_policy=retry_policy)
def normalize_ecmwf(ecmwf_data_path):
    """Normalize ECMWF data into shared target format."""
    df = pd.read_csv(ecmwf_data_path)
    # Placeholder normalization logic
    normalized_path = "normalized_ecmwf_data.csv"
    df.to_csv(normalized_path, index=False)
    return normalized_path

@op(retry_policy=retry_policy)
def normalize_jma(jma_data_path):
    """Normalize JMA data into shared target format."""
    df = pd.read_csv(jma_data_path)
    # Placeholder normalization logic
    normalized_path = "normalized_jma_data.csv"
    df.to_csv(normalized_path, index=False)
    return normalized_path

@op(retry_policy=retry_policy)
def normalize_metoffice(metoffice_data_path):
    """Normalize MetOffice data into shared target format."""
    df = pd.read_csv(metoffice_data_path)
    # Placeholder normalization logic
    normalized_path = "normalized_metoffice_data.csv"
    df.to_csv(normalized_path, index=False)
    return normalized_path

@op(retry_policy=retry_policy)
def normalize_bom(bom_data_path):
    """Normalize BOM data into shared target format."""
    df = pd.read_csv(bom_data_path)
    # Placeholder normalization logic
    normalized_path = "normalized_bom_data.csv"
    df.to_csv(normalized_path, index=False)
    return normalized_path

@op(retry_policy=retry_policy)
def merge_climate_data(
    normalized_noaa, normalized_ecmwf, normalized_jma, normalized_metoffice, normalized_bom
):
    """Merge all normalized climate datasets into unified output."""
    # Read all normalized datasets
    dfs = []
    for path in [normalized_noaa, normalized_ecmwf, normalized_jma, normalized_metoffice, normalized_bom]:
        dfs.append(pd.read_csv(path))
    
    # Concatenate all dataframes
    unified_df = pd.concat(dfs, ignore_index=True)
    
    # Save as parquet
    output_path = "unified_climate_dataset.parquet"
    unified_df.to_parquet(output_path, index=False)
    return output_path

@job
def climate_data_fusion_pipeline():
    """Climate Data Fusion Pipeline with fan-out/fan-in pattern."""
    noaa_data = download_noaa()
    ecmwf_data = download_ecmwf()
    jma_data = download_jma()
    metoffice_data = download_metoffice()
    bom_data = download_bom()
    
    normalized_noaa = normalize_noaa(noaa_data)
    normalized_ecmwf = normalize_ecmwf(ecmwf_data)
    normalized_jma = normalize_jma(jma_data)
    normalized_metoffice = normalize_metoffice(metoffice_data)
    normalized_bom = normalize_bom(bom_data)
    
    merge_climate_data(
        normalized_noaa,
        normalized_ecmwf,
        normalized_jma,
        normalized_metoffice,
        normalized_bom
    )

if __name__ == "__main__":
    climate_data_fusion_pipeline.execute_in_process()