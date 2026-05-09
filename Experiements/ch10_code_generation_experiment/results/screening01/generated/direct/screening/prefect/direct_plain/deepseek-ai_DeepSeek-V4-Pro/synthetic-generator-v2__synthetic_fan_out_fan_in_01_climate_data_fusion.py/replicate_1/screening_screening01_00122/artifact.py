from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import requests
import pandas as pd
import os
from pathlib import Path

# --- Default retry configuration ---
DEFAULT_RETRIES = 3
DEFAULT_RETRY_DELAY = timedelta(minutes=5)

# --- Helper to simulate download (replace with real logic) ---
def _download_file(url: str, output_path: str):
    """Download a file from a URL to a local path."""
    # In a real pipeline, you would use requests.get(url) or ftplib for FTP.
    # For demonstration, we create a minimal CSV with a header.
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    # Simulate a download by writing a placeholder CSV
    df = pd.DataFrame({"station_id": ["SIM"], "temperature": [25.0], "humidity": [60.0]})
    df.to_csv(output_path, index=False)
    return output_path

def _normalize_file(input_path: str, output_path: str):
    """Normalize a CSV file into a standard format."""
    df = pd.read_csv(input_path)
    # Add a source column for traceability
    df["source"] = os.path.basename(input_path).split("_")[0]
    # Standardize column names (example)
    df.columns = [c.lower().strip() for c in df.columns]
    df.to_csv(output_path, index=False)
    return output_path

# --- Download tasks ---
@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def download_noaa() -> str:
    """Download NOAA weather-station CSV data."""
    output = "noaa_data.csv"
    _download_file("ftp://noaa.gov/weather/stations.csv", output)
    return output

@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def download_ecmwf() -> str:
    """Download ECMWF weather-station CSV data."""
    output = "ecmwf_data.csv"
    _download_file("https://ecmwf.int/data/stations.csv", output)
    return output

@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def download_jma() -> str:
    """Download JMA weather-station CSV data."""
    output = "jma_data.csv"
    _download_file("https://jma.go.jp/weather/stations.csv", output)
    return output

@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def download_metoffice() -> str:
    """Download MetOffice weather-station CSV data."""
    output = "metoffice_data.csv"
    _download_file("https://metoffice.gov.uk/data/stations.csv", output)
    return output

@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def download_bom() -> str:
    """Download BOM weather-station CSV data."""
    output = "bom_data.csv"
    _download_file("https://bom.gov.au/observations/stations.csv", output)
    return output

# --- Normalize tasks ---
@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def normalize_noaa(input_file: str) -> str:
    """Normalize NOAA data into the shared target format."""
    output = "normalized_noaa_data.csv"
    _normalize_file(input_file, output)
    return output

@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def normalize_ecmwf(input_file: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    output = "normalized_ecmwf_data.csv"
    _normalize_file(input_file, output)
    return output

@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def normalize_jma(input_file: str) -> str:
    """Normalize JMA data into the shared target format."""
    output = "normalized_jma_data.csv"
    _normalize_file(input_file, output)
    return output

@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def normalize_metoffice(input_file: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    output = "normalized_metoffice_data.csv"
    _normalize_file(input_file, output)
    return output

@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def normalize_bom(input_file: str) -> str:
    """Normalize BOM data into the shared target format."""
    output = "normalized_bom_data.csv"
    _normalize_file(input_file, output)
    return output

# --- Merge task ---
@task(retries=DEFAULT_RETRIES, retry_delay_seconds=int(DEFAULT_RETRY_DELAY.total_seconds()))
def merge_climate_data(
    noaa_file: str,
    ecmwf_file: str,
    jma_file: str,
    metoffice_file: str,
    bom_file: str,
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    dfs = []
    for f in [noaa_file, ecmwf_file, jma_file, metoffice_file, bom_file]:
        df = pd.read_csv(f)
        dfs.append(df)
    merged = pd.concat(dfs, ignore_index=True)
    output = "unified_climate_dataset.parquet"
    merged.to_parquet(output, index=False)
    return output

# --- Main flow ---
@flow(name="climate_data_fusion_pipeline")
def climate_data_fusion_pipeline():
    """
    Climate Data Fusion Pipeline:
    Download weather-station data from five meteorological agencies,
    normalize each source independently, and merge the normalized outputs
    into one unified climate dataset.
    """
    # Fan-out: download all sources in parallel
    noaa_future = download_noaa.submit()
    ecmwf_future = download_ecmwf.submit()
    jma_future = download_jma.submit()
    metoffice_future = download_metoffice.submit()
    bom_future = download_bom.submit()

    # Gather download results
    noaa_file = noaa_future.result()
    ecmwf_file = ecmwf_future.result()
    jma_file = jma_future.result()
    metoffice_file = metoffice_future.result()
    bom_file = bom_future.result()

    # Fan-out: normalize each source in parallel
    norm_noaa_future = normalize_noaa.submit(noaa_file)
    norm_ecmwf_future = normalize_ecmwf.submit(ecmwf_file)
    norm_jma_future = normalize_jma.submit(jma_file)
    norm_metoffice_future = normalize_metoffice.submit(metoffice_file)
    norm_bom_future = normalize_bom.submit(bom_file)

    # Gather normalization results
    norm_noaa = norm_noaa_future.result()
    norm_ecmwf = norm_ecmwf_future.result()
    norm_jma = norm_jma_future.result()
    norm_metoffice = norm_metoffice_future.result()
    norm_bom = norm_bom_future.result()

    # Fan-in: merge all normalized datasets
    merged_file = merge_climate_data(
        noaa_file=norm_noaa,
        ecmwf_file=norm_ecmwf,
        jma_file=norm_jma,
        metoffice_file=norm_metoffice,
        bom_file=norm_bom,
    )

    return merged_file

# --- Local execution ---
if __name__ == "__main__":
    # For deployment scheduling, use a cron schedule: @daily
    # Example deployment command:
    # prefect deployment build climate_data_fusion_pipeline.py:climate_data_fusion_pipeline \
    #   --name "climate_data_fusion_daily" \
    #   --cron "@daily" \
    #   --timezone "UTC" \
    #   --apply
    climate_data_fusion_pipeline()