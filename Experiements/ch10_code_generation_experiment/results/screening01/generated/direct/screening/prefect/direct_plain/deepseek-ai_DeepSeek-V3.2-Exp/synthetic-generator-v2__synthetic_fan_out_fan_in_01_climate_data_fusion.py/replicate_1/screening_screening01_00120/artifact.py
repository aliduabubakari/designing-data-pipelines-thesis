import asyncio
import pandas as pd
import requests
from ftplib import FTP
from pathlib import Path
from typing import List
from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta

# Schedule: @daily
# Start date: 2024-01-01
# Catchup: false
# Retries: 3 with 5 minute delay

@task(retries=3, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def download_noaa() -> str:
    """Download NOAA weather-station CSV data from FTP."""
    ftp_url = "ftp.noaa.gov"
    file_path = "weather/stations.csv"
    local_file = "noaa_data.csv"
    
    try:
        ftp = FTP(ftp_url)
        ftp.login()
        with open(local_file, 'wb') as f:
            ftp.retrbinary(f'RETR {file_path}', f.write)
        ftp.quit()
        print(f"Downloaded NOAA data to {local_file}")
        return local_file
    except Exception as e:
        print(f"Error downloading NOAA data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def download_ecmwf() -> str:
    """Download ECMWF weather-station CSV data from API."""
    url = "https://ecmwf.int/data/stations.csv"
    local_file = "ecmwf_data.csv"
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(local_file, 'wb') as f:
            f.write(response.content)
        print(f"Downloaded ECMWF data to {local_file}")
        return local_file
    except Exception as e:
        print(f"Error downloading ECMWF data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def download_jma() -> str:
    """Download JMA weather-station CSV data from API."""
    url = "https://jma.go.jp/weather/stations.csv"
    local_file = "jma_data.csv"
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(local_file, 'wb') as f:
            f.write(response.content)
        print(f"Downloaded JMA data to {local_file}")
        return local_file
    except Exception as e:
        print(f"Error downloading JMA data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def download_metoffice() -> str:
    """Download MetOffice weather-station CSV data from API."""
    url = "https://metoffice.gov.uk/data/stations.csv"
    local_file = "metoffice_data.csv"
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(local_file, 'wb') as f:
            f.write(response.content)
        print(f"Downloaded MetOffice data to {local_file}")
        return local_file
    except Exception as e:
        print(f"Error downloading MetOffice data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def download_bom() -> str:
    """Download BOM weather-station CSV data from API."""
    url = "https://bom.gov.au/observations/stations.csv"
    local_file = "bom_data.csv"
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(local_file, 'wb') as f:
            f.write(response.content)
        print(f"Downloaded BOM data to {local_file}")
        return local_file
    except Exception as e:
        print(f"Error downloading BOM data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_noaa(input_file: str) -> str:
    """Normalize NOAA data into shared target format."""
    output_file = "normalized_noaa_data.csv"
    
    try:
        df = pd.read_csv(input_file)
        # Example normalization: standardize column names and data types
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        # Add normalization logic here based on actual data format
        df['source'] = 'noaa'
        df.to_csv(output_file, index=False)
        print(f"Normalized NOAA data saved to {output_file}")
        return output_file
    except Exception as e:
        print(f"Error normalizing NOAA data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_ecmwf(input_file: str) -> str:
    """Normalize ECMWF data into shared target format."""
    output_file = "normalized_ecmwf_data.csv"
    
    try:
        df = pd.read_csv(input_file)
        # Example normalization: standardize column names and data types
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        # Add normalization logic here based on actual data format
        df['source'] = 'ecmwf'
        df.to_csv(output_file, index=False)
        print(f"Normalized ECMWF data saved to {output_file}")
        return output_file
    except Exception as e:
        print(f"Error normalizing ECMWF data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_jma(input_file: str) -> str:
    """Normalize JMA data into shared target format."""
    output_file = "normalized_jma_data.csv"
    
    try:
        df = pd.read_csv(input_file)
        # Example normalization: standardize column names and data types
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        # Add normalization logic here based on actual data format
        df['source'] = 'jma'
        df.to_csv(output_file, index=False)
        print(f"Normalized JMA data saved to {output_file}")
        return output_file
    except Exception as e:
        print(f"Error normalizing JMA data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_metoffice(input_file: str) -> str:
    """Normalize MetOffice data into shared target format."""
    output_file = "normalized_metoffice_data.csv"
    
    try:
        df = pd.read_csv(input_file)
        # Example normalization: standardize column names and data types
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        # Add normalization logic here based on actual data format
        df['source'] = 'metoffice'
        df.to_csv(output_file, index=False)
        print(f"Normalized MetOffice data saved to {output_file}")
        return output_file
    except Exception as e:
        print(f"Error normalizing MetOffice data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_bom(input_file: str) -> str:
    """Normalize BOM data into shared target format."""
    output_file = "normalized_bom_data.csv"
    
    try:
        df = pd.read_csv(input_file)
        # Example normalization: standardize column names and data types
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        # Add normalization logic here based on actual data format
        df['source'] = 'bom'
        df.to_csv(output_file, index=False)
        print(f"Normalized BOM data saved to {output_file}")
        return output_file
    except Exception as e:
        print(f"Error normalizing BOM data: {e}")
        raise

@task(retries=3, retry_delay=timedelta(minutes=5))
def merge_climate_data(
    noaa_file: str,
    ecmwf_file: str,
    jma_file: str,
    metoffice_file: str,
    bom_file: str
) -> str:
    """Merge normalized climate datasets into one unified output."""
    output_file = "unified_climate_dataset.parquet"
    
    try:
        # Read all normalized files
        dfs = []
        for file_path in [noaa_file, ecmwf_file, jma_file, metoffice_file, bom_file]:
            df = pd.read_csv(file_path)
            dfs.append(df)
        
        # Merge all dataframes
        merged_df = pd.concat(dfs, ignore_index=True)
        
        # Save as parquet
        merged_df.to_parquet(output_file, index=False)
        print(f"Merged climate data saved to {output_file}")
        return output_file
    except Exception as e:
        print(f"Error merging climate data: {e}")
        raise

@flow(name="climate_data_fusion_pipeline")
def climate_data_fusion_pipeline():
    """Climate Data Fusion Pipeline: Download weather-station data from five meteorological agencies, 
    normalize each source independently, and merge the normalized outputs into one unified climate dataset."""
    
    print("Starting Climate Data Fusion Pipeline")
    
    # Download data from all sources in parallel
    noaa_raw_future = download_noaa.submit()
    ecmwf_raw_future = download_ecmwf.submit()
    jma_raw_future = download_jma.submit()
    metoffice_raw_future = download_metoffice.submit()
    bom_raw_future = download_bom.submit()
    
    # Wait for all downloads to complete
    noaa_raw = noaa_raw_future.result()
    ecmwf_raw = ecmwf_raw_future.result()
    jma_raw = jma_raw_future.result()
    metoffice_raw = metoffice_raw_future.result()
    bom_raw = bom_raw_future.result()
    
    # Normalize data in parallel
    noaa_norm_future = normalize_noaa.submit(noaa_raw)
    ecmwf_norm_future = normalize_ecmwf.submit(ecmwf_raw)
    jma_norm_future = normalize_jma.submit(jma_raw)
    metoffice_norm_future = normalize_metoffice.submit(metoffice_raw)
    bom_norm_future = normalize_bom.submit(bom_raw)
    
    # Wait for all normalizations to complete
    noaa_norm = noaa_norm_future.result()
    ecmwf_norm = ecmwf_norm_future.result()
    jma_norm = jma_norm_future.result()
    metoffice_norm = metoffice_norm_future.result()
    bom_norm = bom_norm_future.result()
    
    # Merge all normalized data
    merged_data = merge_climate_data(
        noaa_norm,
        ecmwf_norm,
        jma_norm,
        metoffice_norm,
        bom_norm
    )
    
    print(f"Pipeline completed successfully. Output: {merged_data}")
    return merged_data

if __name__ == "__main__":
    # For local execution
    climate_data_fusion_pipeline()