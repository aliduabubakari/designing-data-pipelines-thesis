import os
import pandas as pd
import requests
from ftplib import FTP
from datetime import timedelta
from prefect import flow, task
from prefect.futures import gather


@task(retries=3, retry_delay=timedelta(minutes=5))
def download_noaa():
    ftp = FTP("noaa.gov")
    ftp.login()
    ftp.cwd("/weather")
    with open("noaa_data.csv", "wb") as f:
        ftp.retrbinary("RETR stations.csv", f.write)
    return "noaa_data.csv"


@task(retries=3, retry_delay=timedelta(minutes=5))
def download_ecmwf():
    resp = requests.get("https://ecmwf.int/data/stations.csv")
    resp.raise_for_status()
    with open("ecmwf_data.csv", "wb") as f:
        f.write(resp.content)
    return "ecmwf_data.csv"


@task(retries=3, retry_delay=timedelta(minutes=5))
def download_jma():
    resp = requests.get("https://jma.go.jp/weather/stations.csv")
    resp.raise_for_status()
    with open("jma_data.csv", "wb") as f:
        f.write(resp.content)
    return "jma_data.csv"


@task(retries=3, retry_delay=timedelta(minutes=5))
def download_metoffice():
    resp = requests.get("https://metoffice.gov.uk/data/stations.csv")
    resp.raise_for_status()
    with open("metoffice_data.csv", "wb") as f:
        f.write(resp.content)
    return "metoffice_data.csv"


@task(retries=3, retry_delay=timedelta(minutes=5))
def download_bom():
    resp = requests.get("https://bom.gov.au/observations/stations.csv")
    resp.raise_for_status()
    with open("bom_data.csv", "wb") as f:
        f.write(resp.content)
    return "bom_data.csv"


@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_noaa(file_path: str) -> str:
    df = pd.read_csv(file_path)
    df = df.apply(lambda col: col.str.strip() if col.dtype == "object" else col)
    out_path = "normalized_noaa_data.csv"
    df.to_csv(out_path, index=False)
    return out_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_ecmwf(file_path: str) -> str:
    df = pd.read_csv(file_path)
    df = df.apply(lambda col: col.str.strip() if col.dtype == "object" else col)
    out_path = "normalized_ecmwf_data.csv"
    df.to_csv(out_path, index=False)
    return out_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_jma(file_path: str) -> str:
    df = pd.read_csv(file_path)
    df = df.apply(lambda col: col.str.strip() if col.dtype == "object" else col)
    out_path = "normalized_jma_data.csv"
    df.to_csv(out_path, index=False)
    return out_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_metoffice(file_path: str) -> str:
    df = pd.read_csv(file_path)
    df = df.apply(lambda col: col.str.strip() if col.dtype == "object" else col)
    out_path = "normalized_metoffice_data.csv"
    df.to_csv(out_path, index=False)
    return out_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_bom(file_path: str) -> str:
    df = pd.read_csv(file_path)
    df = df.apply(lambda col: col.str.strip() if col.dtype == "object" else col)
    out_path = "normalized_bom_data.csv"
    df.to_csv(out_path, index=False)
    return out_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def merge_climate_data(*file_paths: str) -> str:
    dfs = [pd.read_csv(fp) for fp in file_paths]
    merged = pd.concat(dfs, ignore_index=True)
    out_path = "unified_climate_dataset.parquet"
    merged.to_parquet(out_path, index=False)
    return out_path


@flow(name="climate_data_fusion_pipeline")
def run_pipeline():
    # Schedule type: cron @daily
    # Catchup/backfill: false
    # Deployment scheduling can be configured via:
    # prefect deployment create -n climate_data_fusion_pipeline -q default -s "0 0 * * *" --no-catchup
    # This sets up a daily cron trigger with backfill disabled.

    # Fan-out: Download raw data from external sources
    dl_futures = [
        download_noaa.submit(),
        download_ecmwf.submit(),
        download_jma.submit(),
        download_metoffice.submit(),
        download_bom.submit()
    ]
    dl_results = gather(*dl_futures)

    # Fan-out: Normalize each source independently
    norm_futures = [
        normalize_noaa.submit(dl_results[0]),
        normalize_ecmwf.submit(dl_results[1]),
        normalize_jma.submit(dl_results[2]),
        normalize_metoffice.submit(dl_results[3]),
        normalize_bom.submit(dl_results[4])
    ]
    norm_results = gather(*norm_futures)

    # Fan-in: Merge normalized outputs into unified dataset
    merge_climate_data(*norm_results)


if __name__ == "__main__":
    run_pipeline()