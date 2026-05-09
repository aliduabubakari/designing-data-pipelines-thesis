from prefect import flow, task
import requests
import pandas as pd
from pathlib import Path

# Define retry settings as per pipeline description
RETRY_SETTINGS = dict(retries=3, retry_delay_seconds=300)  # PT5M = 300 seconds

@task(**RETRY_SETTINGS)
def download_noaa():
    url = "ftp://noaa.gov/weather/stations.csv"
    # Since requests doesn't support FTP, we use pandas which can handle FTP URLs
    df = pd.read_csv(url)
    df.to_csv("noaa_data.csv", index=False)
    return "noaa_data.csv"

@task(**RETRY_SETTINGS)
def download_ecmwf():
    url = "https://ecmwf.int/data/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open("ecmwf_data.csv", "wb") as f:
        f.write(response.content)
    return "ecmwf_data.csv"

@task(**RETRY_SETTINGS)
def download_jma():
    url = "https://jma.go.jp/weather/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open("jma_data.csv", "wb") as f:
        f.write(response.content)
    return "jma_data.csv"

@task(**RETRY_SETTINGS)
def download_metoffice():
    url = "https://metoffice.gov.uk/data/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open("metoffice_data.csv", "wb") as f:
        f.write(response.content)
    return "metoffice_data.csv"

@task(**RETRY_SETTINGS)
def download_bom():
    url = "https://bom.gov.au/observations/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open("bom_data.csv", "wb") as f:
        f.write(response.content)
    return "bom_data.csv"

@task(**RETRY_SETTINGS)
def normalize_noaa(input_path: str):
    df = pd.read_csv(input_path)
    # Placeholder normalization: ensure consistent columns
    normalized_df = df.copy()
    normalized_df.to_csv("normalized_noaa_data.csv", index=False)
    return "normalized_noaa_data.csv"

@task(**RETRY_SETTINGS)
def normalize_ecmwf(input_path: str):
    df = pd.read_csv(input_path)
    normalized_df = df.copy()
    normalized_df.to_csv("normalized_ecmwf_data.csv", index=False)
    return "normalized_ecmwf_data.csv"

@task(**RETRY_SETTINGS)
def normalize_jma(input_path: str):
    df = pd.read_csv(input_path)
    normalized_df = df.copy()
    normalized_df.to_csv("normalized_jma_data.csv", index=False)
    return "normalized_jma_data.csv"

@task(**RETRY_SETTINGS)
def normalize_metoffice(input_path: str):
    df = pd.read_csv(input_path)
    normalized_df = df.copy()
    normalized_df.to_csv("normalized_metoffice_data.csv", index=False)
    return "normalized_metoffice_data.csv"

@task(**RETRY_SETTINGS)
def normalize_bom(input_path: str):
    df = pd.read_csv(input_path)
    normalized_df = df.copy()
    normalized_df.to_csv("normalized_bom_data.csv", index=False)
    return "normalized_bom_data.csv"

@task(**RETRY_SETTINGS)
def merge_climate_data(
    noaa_path: str,
    ecmwf_path: str,
    jma_path: str,
    metoffice_path: str,
    bom_path: str
):
    dfs = []
    for path in [noaa_path, ecmwf_path, jma_path, metoffice_path, bom_path]:
        df = pd.read_csv(path)
        dfs.append(df)
    merged_df = pd.concat(dfs, ignore_index=True)
    merged_df.to_parquet("unified_climate_dataset.parquet", index=False)
    return "unified_climate_dataset.parquet"

@flow(name="climate_data_fusion_pipeline")
def climate_data_fusion_pipeline():
    # Download raw data in parallel
    noaa_future = download_noaa.submit()
    ecmwf_future = download_ecmwf.submit()
    jma_future = download_jma.submit()
    metoffice_future = download_metoffice.submit()
    bom_future = download_bom.submit()

    # Wait for downloads and normalize in parallel
    noaa_norm = normalize_noaa.submit(noaa_future.result())
    ecmwf_norm = normalize_ecmwf.submit(ecmwf_future.result())
    jma_norm = normalize_jma.submit(jma_future.result())
    metoffice_norm = normalize_metoffice.submit(metoffice_future.result())
    bom_norm = normalize_bom.submit(bom_future.result())

    # Merge all normalized data
    merge_climate_data(
        noaa_norm.result(),
        ecmwf_norm.result(),
        jma_norm.result(),
        metoffice_norm.result(),
        bom_norm.result()
    )

# Note: For scheduling, deploy this flow with a cron schedule of "@daily"
# and set catchup=False in the deployment configuration.
if __name__ == "__main__":
    climate_data_fusion_pipeline()