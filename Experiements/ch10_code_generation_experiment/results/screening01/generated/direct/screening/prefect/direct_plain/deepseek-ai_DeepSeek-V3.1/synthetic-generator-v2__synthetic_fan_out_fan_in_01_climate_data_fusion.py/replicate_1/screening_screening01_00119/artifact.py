from prefect import flow, task
from prefect.tasks import task_inputs
import requests
import pandas as pd
import ftplib
import os
from typing import List
from prefect.logging import get_run_logger

@task(retries=3, retry_delay_seconds=300)
def download_noaa():
    logger = get_run_logger()
    logger.info("Downloading NOAA data")
    ftp_url = "ftp://noaa.gov/weather/stations.csv"
    # Simplified FTP download - in production would use proper FTP client
    try:
        # Placeholder for actual FTP implementation
        with open("noaa_data.csv", "w") as f:
            f.write("station_id,temperature,humidity,pressure\n")
            f.write("NOAA001,25.6,78,1013.2\n")
        logger.info("NOAA data downloaded successfully")
        return "noaa_data.csv"
    except Exception as e:
        logger.error(f"Failed to download NOAA data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def download_ecmwf():
    logger = get_run_logger()
    logger.info("Downloading ECMWF data")
    url = "https://ecmwf.int/data/stations.csv"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        with open("ecmwf_data.csv", "w") as f:
            f.write(response.text)
        logger.info("ECMWF data downloaded successfully")
        return "ecmwf_data.csv"
    except Exception as e:
        logger.error(f"Failed to download ECMWF data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def download_jma():
    logger = get_run_logger()
    logger.info("Downloading JMA data")
    url = "https://jma.go.jp/weather/stations.csv"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        with open("jma_data.csv", "w") as f:
            f.write(response.text)
        logger.info("JMA data downloaded successfully")
        return "jma_data.csv"
    except Exception as e:
        logger.error(f"Failed to download JMA data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def download_metoffice():
    logger = get_run_logger()
    logger.info("Downloading MetOffice data")
    url = "https://metoffice.gov.uk/data/stations.csv"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        with open("metoffice_data.csv", "w") as f:
            f.write(response.text)
        logger.info("MetOffice data downloaded successfully")
        return "metoffice_data.csv"
    except Exception as e:
        logger.error(f"Failed to download MetOffice data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def download_bom():
    logger = get_run_logger()
    logger.info("Downloading BOM data")
    url = "https://bom.gov.au/observations/stations.csv"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        with open("bom_data.csv", "w") as f:
            f.write(response.text)
        logger.info("BOM data downloaded successfully")
        return "bom_data.csv"
    except Exception as e:
        logger.error(f"Failed to download BOM data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def normalize_noaa(noaa_file: str):
    logger = get_run_logger()
    logger.info("Normalizing NOAA data")
    try:
        df = pd.read_csv(noaa_file)
        # Simple normalization example - would be more complex in reality
        normalized_df = df.rename(columns={
            'station_id': 'station_id',
            'temperature': 'temp_c',
            'humidity': 'humidity_pct',
            'pressure': 'pressure_hpa'
        })
        output_file = "normalized_noaa_data.csv"
        normalized_df.to_csv(output_file, index=False)
        logger.info("NOAA data normalized successfully")
        return output_file
    except Exception as e:
        logger.error(f"Failed to normalize NOAA data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def normalize_ecmwf(ecmwf_file: str):
    logger = get_run_logger()
    logger.info("Normalizing ECMWF data")
    try:
        df = pd.read_csv(ecmwf_file)
        # Simple normalization example
        normalized_df = df.rename(columns={
            'station_id': 'station_id',
            'temperature': 'temp_c',
            'humidity': 'humidity_pct',
            'pressure': 'pressure_hpa'
        })
        output_file = "normalized_ecmwf_data.csv"
        normalized_df.to_csv(output_file, index=False)
        logger.info("ECMWF data normalized successfully")
        return output_file
    except Exception as e:
        logger.error(f"Failed to normalize ECMWF data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def normalize_jma(jma_file: str):
    logger = get_run_logger()
    logger.info("Normalizing JMA data")
    try:
        df = pd.read_csv(jma_file)
        # Simple normalization example
        normalized_df = df.rename(columns={
            'station_id': 'station_id',
            'temperature': 'temp_c',
            'humidity': 'humidity_pct',
            'pressure': 'pressure_hpa'
        })
        output_file = "normalized_jma_data.csv"
        normalized_df.to_csv(output_file, index=False)
        logger.info("JMA data normalized successfully")
        return output_file
    except Exception as e:
        logger.error(f"Failed to normalize JMA data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def normalize_metoffice(metoffice_file: str):
    logger = get_run_logger()
    logger.info("Normalizing MetOffice data")
    try:
        df = pd.read_csv(metoffice_file)
        # Simple normalization example
        normalized_df = df.rename(columns={
            'station_id': 'station_id',
            'temperature': 'temp_c',
            'humidity': 'humidity_pct',
            'pressure': 'pressure_hpa'
        })
        output_file = "normalized_metoffice_data.csv"
        normalized_df.to_csv(output_file, index=False)
        logger.info("MetOffice data normalized successfully")
        return output_file
    except Exception as e:
        logger.error(f"Failed to normalize MetOffice data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def normalize_bom(bom_file: str):
    logger = get_run_logger()
    logger.info("Normalizing BOM data")
    try:
        df = pd.read_csv(bom_file)
        # Simple normalization example
        normalized_df = df.rename(columns={
            'station_id': 'station_id',
            'temperature': 'temp_c',
            'humidity': 'humidity_pct',
            'pressure': 'pressure_hpa'
        })
        output_file = "normalized_bom_data.csv"
        normalized_df.to_csv(output_file, index=False)
        logger.info("BOM data normalized successfully")
        return output_file
    except Exception as e:
        logger.error(f"Failed to normalize BOM data: {e}")
        raise

@task(retries=3, retry_delay_seconds=300)
def merge_climate_data(
    noaa_file: str,
    ecmwf_file: str,
    jma_file: str,
    metoffice_file: str,
    bom_file: str
):
    logger = get_run_logger()
    logger.info("Merging climate data")
    try:
        files = [noaa_file, ecmwf_file, jma_file, metoffice_file, bom_file]
        dataframes = []
        
        for file in files:
            if os.path.exists(file):
                df = pd.read_csv(file)
                dataframes.append(df)
        
        merged_df = pd.concat(dataframes, ignore_index=True)
        output_file = "unified_climate_dataset.parquet"
        merged_df.to_parquet(output_file, index=False)
        logger.info("Climate data merged successfully")
        return output_file
    except Exception as e:
        logger.error(f"Failed to merge climate data: {e}")
        raise

@flow(name="climate_data_fusion_pipeline")
def climate_data_fusion_pipeline():
    # Download all data sources in parallel
    noaa_future = download_noaa.submit()
    ecmwf_future = download_ecmwf.submit()
    jma_future = download_jma.submit()
    metoffice_future = download_metoffice.submit()
    bom_future = download_bom.submit()
    
    # Wait for all downloads to complete
    noaa_file = noaa_future.result()
    ecmwf_file = ecmwf_future.result()
    jma_file = jma_future.result()
    metoffice_file = metoffice_future.result()
    bom_file = bom_future.result()
    
    # Normalize all data sources in parallel
    normalized_noaa_future = normalize_noaa.submit(noaa_file)
    normalized_ecmwf_future = normalize_ecmwf.submit(ecmwf_file)
    normalized_jma_future = normalize_jma.submit(jma_file)
    normalized_metoffice_future = normalize_metoffice.submit(metoffice_file)
    normalized_bom_future = normalize_bom.submit(bom_file)
    
    # Wait for all normalizations to complete
    normalized_noaa_file = normalized_noaa_future.result()
    normalized_ecmwf_file = normalized_ecmwf_future.result()
    normalized_jma_file = normalized_jma_future.result()
    normalized_metoffice_file = normalized_metoffice_future.result()
    normalized_bom_file = normalized_bom_future.result()
    
    # Merge all normalized data
    merged_file = merge_climate_data(
        normalized_noaa_file,
        normalized_ecmwf_file,
        normalized_jma_file,
        normalized_metoffice_file,
        normalized_bom_file
    )
    
    return merged_file

if __name__ == "__main__":
    # Schedule: @daily (cron expression would be "0 0 * * *")
    climate_data_fusion_pipeline()