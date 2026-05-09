import ftplib
import requests
import pandas as pd
from dagster import op, job, RetryPolicy

# Retry policy: 3 retries with 5 minute delay
retry_policy = RetryPolicy(max_retries=3, delay=300)

@op(retry_policy=retry_policy)
def download_noaa() -> str:
    """Download NOAA weather-station CSV data via FTP."""
    ftp = ftplib.FTP("noaa.gov")
    ftp.login()
    with open("noaa_data.csv", "wb") as f:
        ftp.retrbinary("RETR /weather/stations.csv", f.write)
    ftp.quit()
    return "noaa_data.csv"

@op(retry_policy=retry_policy)
def download_ecmwf() -> str:
    """Download ECMWF weather-station CSV data via HTTP API."""
    response = requests.get("https://ecmwf.int/data/stations.csv")
    response.raise_for_status()
    with open("ecmwf_data.csv", "wb") as f:
        f.write(response.content)
    return "ecmwf_data.csv"

@op(retry_policy=retry_policy)
def download_jma() -> str:
    """Download JMA weather-station CSV data via HTTP API."""
    response = requests.get("https://jma.go.jp/weather/stations.csv")
    response.raise_for_status()
    with open("jma_data.csv", "wb") as f:
        f.write(response.content)
    return "jma_data.csv"

@op(retry_policy=retry_policy)
def download_metoffice() -> str:
    """Download MetOffice weather-station CSV data via HTTP API."""
    response = requests.get("https://metoffice.gov.uk/data/stations.csv")
    response.raise_for_status()
    with open("metoffice_data.csv", "wb") as f:
        f.write(response.content)
    return "metoffice_data.csv"

@op(retry_policy=retry_policy)
def download_bom() -> str:
    """Download BOM weather-station CSV data via HTTP API."""
    response = requests.get("https://bom.gov.au/observations/stations.csv")
    response.raise_for_status()
    with open("bom_data.csv", "wb") as f:
        f.write(response.content)
    return "bom_data.csv"

@op(retry_policy=retry_policy)
def normalize_noaa(input_file: str) -> str:
    """Normalize NOAA data into the shared target format."""
    df = pd.read_csv(input_file)
    # Example normalization: standardize column names, handle missing values
    df.columns = df.columns.str.lower().str.replace(' ', '_')
    df.to_csv("normalized_noaa_data.csv", index=False)
    return "normalized_noaa_data.csv"

@op(retry_policy=retry_policy)
def normalize_ecmwf(input_file: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    df = pd.read_csv(input_file)
    df.columns = df.columns.str.lower().str.replace(' ', '_')
    df.to_csv("normalized_ecmwf_data.csv", index=False)
    return "normalized_ecmwf_data.csv"

@op(retry_policy=retry_policy)
def normalize_jma(input_file: str) -> str:
    """Normalize JMA data into the shared target format."""
    df = pd.read_csv(input_file)
    df.columns = df.columns.str.lower().str.replace(' ', '_')
    df.to_csv("normalized_jma_data.csv", index=False)
    return "normalized_jma_data.csv"

@op(retry_policy=retry_policy)
def normalize_metoffice(input_file: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    df = pd.read_csv(input_file)
    df.columns = df.columns.str.lower().str.replace(' ', '_')
    df.to_csv("normalized_metoffice_data.csv", index=False)
    return "normalized_metoffice_data.csv"

@op(retry_policy=retry_policy)
def normalize_bom(input_file: str) -> str:
    """Normalize BOM data into the shared target format."""
    df = pd.read_csv(input_file)
    df.columns = df.columns.str.lower().str.replace(' ', '_')
    df.to_csv("normalized_bom_data.csv", index=False)
    return "normalized_bom_data.csv"

@op(retry_policy=retry_policy)
def merge_climate_data(
    noaa_file: str,
    ecmwf_file: str,
    jma_file: str,
    metoffice_file: str,
    bom_file: str
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    # Read all normalized datasets
    dfs = [
        pd.read_csv(noaa_file),
        pd.read_csv(ecmwf_file),
        pd.read_csv(jma_file),
        pd.read_csv(metoffice_file),
        pd.read_csv(bom_file)
    ]
    # Concatenate and write to parquet
    merged = pd.concat(dfs, ignore_index=True)
    merged.to_parquet("unified_climate_dataset.parquet", index=False)
    return "unified_climate_dataset.parquet"

@job
def climate_data_fusion_pipeline():
    """Fan-out/fan-in pipeline for downloading, normalizing, and merging climate data."""
    noaa_raw = download_noaa()
    ecmwf_raw = download_ecmwf()
    jma_raw = download_jma()
    metoffice_raw = download_metoffice()
    bom_raw = download_bom()

    noaa_norm = normalize_noaa(noaa_raw)
    ecmwf_norm = normalize_ecmwf(ecmwf_raw)
    jma_norm = normalize_jma(jma_raw)
    metoffice_norm = normalize_metoffice(metoffice_raw)
    bom_norm = normalize_bom(bom_raw)

    merge_climate_data(
        noaa_norm,
        ecmwf_norm,
        jma_norm,
        metoffice_norm,
        bom_norm
    )

if __name__ == "__main__":
    climate_data_fusion_pipeline.execute_in_process()