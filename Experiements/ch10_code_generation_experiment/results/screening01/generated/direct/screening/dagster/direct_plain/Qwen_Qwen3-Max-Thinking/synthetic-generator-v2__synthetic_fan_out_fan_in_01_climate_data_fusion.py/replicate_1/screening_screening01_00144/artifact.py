import os
import pandas as pd
import requests
from ftplib import FTP
from dagster import job, op, RetryPolicy


# Retry policy as specified: 3 retries with 5-minute delay
RETRY_POLICY = RetryPolicy(max_retries=3, delay=300)


@op(retry_policy=RETRY_POLICY)
def download_noaa():
    # NOAA uses FTP
    with FTP("noaa.gov") as ftp:
        ftp.login()
        with open("noaa_data.csv", "wb") as f:
            ftp.retrbinary("RETR /weather/stations.csv", f.write)
    return "noaa_data.csv"


@op(retry_policy=RETRY_POLICY)
def download_ecmwf():
    url = "https://ecmwf.int/data/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open("ecmwf_data.csv", "wb") as f:
        f.write(response.content)
    return "ecmwf_data.csv"


@op(retry_policy=RETRY_POLICY)
def download_jma():
    url = "https://jma.go.jp/weather/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open("jma_data.csv", "wb") as f:
        f.write(response.content)
    return "jma_data.csv"


@op(retry_policy=RETRY_POLICY)
def download_metoffice():
    url = "https://metoffice.gov.uk/data/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open("metoffice_data.csv", "wb") as f:
        f.write(response.content)
    return "metoffice_data.csv"


@op(retry_policy=RETRY_POLICY)
def download_bom():
    url = "https://bom.gov.au/observations/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    with open("bom_data.csv", "wb") as f:
        f.write(response.content)
    return "bom_data.csv"


@op(retry_policy=RETRY_POLICY)
def normalize_noaa(noaa_file: str):
    df = pd.read_csv(noaa_file)
    # Placeholder normalization: ensure consistent columns
    normalized_df = df.rename(columns=str.lower).assign(source="NOAA")
    output_file = "normalized_noaa_data.csv"
    normalized_df.to_csv(output_file, index=False)
    return output_file


@op(retry_policy=RETRY_POLICY)
def normalize_ecmwf(ecmwf_file: str):
    df = pd.read_csv(ecmwf_file)
    normalized_df = df.rename(columns=str.lower).assign(source="ECMWF")
    output_file = "normalized_ecmwf_data.csv"
    normalized_df.to_csv(output_file, index=False)
    return output_file


@op(retry_policy=RETRY_POLICY)
def normalize_jma(jma_file: str):
    df = pd.read_csv(jma_file)
    normalized_df = df.rename(columns=str.lower).assign(source="JMA")
    output_file = "normalized_jma_data.csv"
    normalized_df.to_csv(output_file, index=False)
    return output_file


@op(retry_policy=RETRY_POLICY)
def normalize_metoffice(metoffice_file: str):
    df = pd.read_csv(metoffice_file)
    normalized_df = df.rename(columns=str.lower).assign(source="MetOffice")
    output_file = "normalized_metoffice_data.csv"
    normalized_df.to_csv(output_file, index=False)
    return output_file


@op(retry_policy=RETRY_POLICY)
def normalize_bom(bom_file: str):
    df = pd.read_csv(bom_file)
    normalized_df = df.rename(columns=str.lower).assign(source="BOM")
    output_file = "normalized_bom_data.csv"
    normalized_df.to_csv(output_file, index=False)
    return output_file


@op(retry_policy=RETRY_POLICY)
def merge_climate_data(
    noaa_norm: str,
    ecmwf_norm: str,
    jma_norm: str,
    metoffice_norm: str,
    bom_norm: str,
):
    files = [noaa_norm, ecmwf_norm, jma_norm, metoffice_norm, bom_norm]
    dfs = [pd.read_csv(f) for f in files]
    merged_df = pd.concat(dfs, ignore_index=True)
    output_file = "unified_climate_dataset.parquet"
    merged_df.to_parquet(output_file, index=False)
    return output_file


@job
def climate_data_fusion_pipeline():
    # Fan-out: download all sources in parallel
    noaa_raw = download_noaa()
    ecmwf_raw = download_ecmwf()
    jma_raw = download_jma()
    metoffice_raw = download_metoffice()
    bom_raw = download_bom()

    # Normalize each
    noaa_norm = normalize_noaa(noaa_raw)
    ecmwf_norm = normalize_ecmwf(ecmwf_raw)
    jma_norm = normalize_jma(jma_raw)
    metoffice_norm = normalize_metoffice(metoffice_raw)
    bom_norm = normalize_bom(bom_raw)

    # Fan-in: merge all normalized data
    merge_climate_data(
        noaa_norm,
        ecmwf_norm,
        jma_norm,
        metoffice_norm,
        bom_norm,
    )


if __name__ == "__main__":
    climate_data_fusion_pipeline.execute_in_process()