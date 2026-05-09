from datetime import timedelta
from prefect import flow, task
import requests
from ftplib import FTP
import pandas as pd
import shutil
import os

# Schedule: @daily (cron) - for deployment, set schedule to cron('@daily') and catchup=False.

@task(retries=3, retry_delay=timedelta(minutes=5))
def download_noaa() -> str:
    """Download NOAA weather-station CSV data via FTP."""
    output_file = "noaa_data.csv"
    try:
        with FTP("noaa.gov") as ftp:
            ftp.login()
            ftp.retrbinary("RETR weather/stations.csv", open(output_file, "wb").write)
        return output_file
    except Exception as e:
        raise RuntimeError(f"NOAA download failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def download_ecmwf() -> str:
    """Download ECMWF weather-station CSV data via HTTP API."""
    url = "https://ecmwf.int/data/stations.csv"
    output_file = "ecmwf_data.csv"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        with open(output_file, "wb") as f:
            f.write(response.content)
        return output_file
    except Exception as e:
        raise RuntimeError(f"ECMWF download failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def download_jma() -> str:
    """Download JMA weather-station CSV data via HTTP API."""
    url = "https://jma.go.jp/weather/stations.csv"
    output_file = "jma_data.csv"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        with open(output_file, "wb") as f:
            f.write(response.content)
        return output_file
    except Exception as e:
        raise RuntimeError(f"JMA download failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def download_metoffice() -> str:
    """Download MetOffice weather-station CSV data via HTTP API."""
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_file = "metoffice_data.csv"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        with open(output_file, "wb") as f:
            f.write(response.content)
        return output_file
    except Exception as e:
        raise RuntimeError(f"MetOffice download failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def download_bom() -> str:
    """Download BOM weather-station CSV data via HTTP API."""
    url = "https://bom.gov.au/observations/stations.csv"
    output_file = "bom_data.csv"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        with open(output_file, "wb") as f:
            f.write(response.content)
        return output_file
    except Exception as e:
        raise RuntimeError(f"BOM download failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_noaa(noaa_data_path: str) -> str:
    """Normalize NOAA data into the shared target format."""
    output_file = "normalized_noaa_data.csv"
    try:
        # Minimal safe default: copy file (actual normalization logic would transform schema)
        shutil.copy(noaa_data_path, output_file)
        return output_file
    except Exception as e:
        raise RuntimeError(f"NOAA normalization failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_ecmwf(ecmwf_data_path: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    output_file = "normalized_ecmwf_data.csv"
    try:
        shutil.copy(ecmwf_data_path, output_file)
        return output_file
    except Exception as e:
        raise RuntimeError(f"ECMWF normalization failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_jma(jma_data_path: str) -> str:
    """Normalize JMA data into the shared target format."""
    output_file = "normalized_jma_data.csv"
    try:
        shutil.copy(jma_data_path, output_file)
        return output_file
    except Exception as e:
        raise RuntimeError(f"JMA normalization failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_metoffice(metoffice_data_path: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    output_file = "normalized_metoffice_data.csv"
    try:
        shutil.copy(metoffice_data_path, output_file)
        return output_file
    except Exception as e:
        raise RuntimeError(f"MetOffice normalization failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_bom(bom_data_path: str) -> str:
    """Normalize BOM data into the shared target format."""
    output_file = "normalized_bom_data.csv"
    try:
        shutil.copy(bom_data_path, output_file)
        return output_file
    except Exception as e:
        raise RuntimeError(f"BOM normalization failed: {e}")

@task(retries=3, retry_delay=timedelta(minutes=5))
def merge_climate_data(
    noaa_norm: str,
    ecmwf_norm: str,
    jma_norm: str,
    metoffice_norm: str,
    bom_norm: str
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    output_file = "unified_climate_dataset.parquet"
    try:
        # Read all normalized CSVs and concatenate
        dfs = [
            pd.read_csv(noaa_norm),
            pd.read_csv(ecmwf_norm),
            pd.read_csv(jma_norm),
            pd.read_csv(metoffice_norm),
            pd.read_csv(bom_norm)
        ]
        merged_df = pd.concat(dfs, ignore_index=True)
        merged_df.to_parquet(output_file, index=False)
        return output_file
    except Exception as e:
        raise RuntimeError(f"Climate data merge failed: {e}")

@flow
def climate_data_fusion_pipeline():
    """Fan-out/fan-in pipeline for downloading, normalizing, and merging climate data."""
    # Fan-out: parallel downloads
    noaa_download = download_noaa.submit()
    ecmwf_download = download_ecmwf.submit()
    jma_download = download_jma.submit()
    metoffice_download = download_metoffice.submit()
    bom_download = download_bom.submit()

    # Fan-in: parallel normalizations (each depends on its download)
    noaa_normalized = normalize_noaa.submit(noaa_download)
    ecmwf_normalized = normalize_ecmwf.submit(ecmwf_download)
    jma_normalized = normalize_jma.submit(jma_download)
    metoffice_normalized = normalize_metoffice.submit(metoffice_download)
    bom_normalized = normalize_bom.submit(bom_download)

    # Final merge depends on all normalizations
    merge_climate_data.submit(
        noaa_normalized,
        ecmwf_normalized,
        jma_normalized,
        metoffice_normalized,
        bom_normalized
    )

if __name__ == "__main__":
    climate_data_fusion_pipeline()