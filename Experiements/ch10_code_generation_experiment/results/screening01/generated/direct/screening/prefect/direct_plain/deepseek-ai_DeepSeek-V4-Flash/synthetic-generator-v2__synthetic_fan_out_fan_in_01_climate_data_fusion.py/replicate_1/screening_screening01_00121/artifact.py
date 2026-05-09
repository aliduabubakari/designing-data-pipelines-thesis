import csv
import io
import os
import subprocess
import sys
from pathlib import Path
from typing import List

import pandas as pd
import requests

from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.logging import get_run_logger


# ---------------------------------------------------------------------------
# Helper constants
# ---------------------------------------------------------------------------
DATA_DIR = Path("data")
DATA_DIR.mkdir(exist_ok=True)

RETRY_SETTINGS = dict(retries=3, retry_delay_seconds=300)  # PT5M = 300 seconds

# Source URLs (using https where possible, ftp for NOAA)
NOAA_URL = "ftp://noaa.gov/weather/stations.csv"
ECMWF_URL = "https://ecmwf.int/data/stations.csv"
JMA_URL = "https://jma.go.jp/weather/stations.csv"
METOFFICE_URL = "https://metoffice.gov.uk/data/stations.csv"
BOM_URL = "https://bom.gov.au/observations/stations.csv"

# Output file paths
RAW_FILES = {
    "noaa": DATA_DIR / "noaa_data.csv",
    "ecmwf": DATA_DIR / "ecmwf_data.csv",
    "jma": DATA_DIR / "jma_data.csv",
    "metoffice": DATA_DIR / "metoffice_data.csv",
    "bom": DATA_DIR / "bom_data.csv",
}

NORMALIZED_FILES = {
    "noaa": DATA_DIR / "normalized_noaa_data.csv",
    "ecmwf": DATA_DIR / "normalized_ecmwf_data.csv",
    "jma": DATA_DIR / "normalized_jma_data.csv",
    "metoffice": DATA_DIR / "normalized_metoffice_data.csv",
    "bom": DATA_DIR / "normalized_bom_data.csv",
}

UNIFIED_OUTPUT = DATA_DIR / "unified_climate_dataset.parquet"


# ---------------------------------------------------------------------------
# Download tasks (one per agency)
# ---------------------------------------------------------------------------
@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=300)
def download_noaa() -> str:
    """Download NOAA weather-station CSV data."""
    logger = get_run_logger()
    url = NOAA_URL
    dest = RAW_FILES["noaa"]
    logger.info(f"Downloading NOAA data from {url}")
    # Use curl for FTP (requests may not support FTP natively)
    subprocess.run(
        ["curl", "-s", "-o", str(dest), url],
        check=True,
        capture_output=True,
    )
    logger.info(f"NOAA data saved to {dest}")
    return str(dest)


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=300)
def download_ecmwf() -> str:
    """Download ECMWF weather-station CSV data."""
    logger = get_run_logger()
    url = ECMWF_URL
    dest = RAW_FILES["ecmwf"]
    logger.info(f"Downloading ECMWF data from {url}")
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    dest.write_bytes(resp.content)
    logger.info(f"ECMWF data saved to {dest}")
    return str(dest)


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=300)
def download_jma() -> str:
    """Download JMA weather-station CSV data."""
    logger = get_run_logger()
    url = JMA_URL
    dest = RAW_FILES["jma"]
    logger.info(f"Downloading JMA data from {url}")
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    dest.write_bytes(resp.content)
    logger.info(f"JMA data saved to {dest}")
    return str(dest)


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=300)
def download_metoffice() -> str:
    """Download MetOffice weather-station CSV data."""
    logger = get_run_logger()
    url = METOFFICE_URL
    dest = RAW_FILES["metoffice"]
    logger.info(f"Downloading MetOffice data from {url}")
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    dest.write_bytes(resp.content)
    logger.info(f"MetOffice data saved to {dest}")
    return str(dest)


@task(cache_key_fn=task_input_hash, retries=3, retry_delay_seconds=300)
def download_bom() -> str:
    """Download BOM weather-station CSV data."""
    logger = get_run_logger()
    url = BOM_URL
    dest = RAW_FILES["bom"]
    logger.info(f"Downloading BOM data from {url}")
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    dest.write_bytes(resp.content)
    logger.info(f"BOM data saved to {dest}")
    return str(dest)


# ---------------------------------------------------------------------------
# Normalization tasks (one per agency)
# ---------------------------------------------------------------------------
def _normalize_csv(input_path: str, output_path: Path, source_name: str) -> str:
    """
    Generic CSV normalizer:
    - Reads raw CSV
    - Adds a 'source' column with the agency name
    - Standardizes column names to lowercase
    - Writes normalized CSV
    """
    logger = get_run_logger()
    logger.info(f"Normalizing {source_name} data from {input_path}")
    df = pd.read_csv(input_path)
    # Standardize column names
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    # Add source identifier
    df["source"] = source_name
    # Ensure required columns exist (add placeholders if missing)
    for col in ["station_id", "temperature", "humidity", "timestamp"]:
        if col not in df.columns:
            df[col] = None
    # Write normalized output
    df.to_csv(output_path, index=False)
    logger.info(f"Normalized {source_name} data saved to {output_path}")
    return str(output_path)


@task(retries=3, retry_delay_seconds=300)
def normalize_noaa(raw_path: str) -> str:
    """Normalize NOAA data into the shared target format."""
    return _normalize_csv(raw_path, NORMALIZED_FILES["noaa"], "NOAA")


@task(retries=3, retry_delay_seconds=300)
def normalize_ecmwf(raw_path: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    return _normalize_csv(raw_path, NORMALIZED_FILES["ecmwf"], "ECMWF")


@task(retries=3, retry_delay_seconds=300)
def normalize_jma(raw_path: str) -> str:
    """Normalize JMA data into the shared target format."""
    return _normalize_csv(raw_path, NORMALIZED_FILES["jma"], "JMA")


@task(retries=3, retry_delay_seconds=300)
def normalize_metoffice(raw_path: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    return _normalize_csv(raw_path, NORMALIZED_FILES["metoffice"], "MetOffice")


@task(retries=3, retry_delay_seconds=300)
def normalize_bom(raw_path: str) -> str:
    """Normalize BOM data into the shared target format."""
    return _normalize_csv(raw_path, NORMALIZED_FILES["bom"], "BOM")


# ---------------------------------------------------------------------------
# Merge task
# ---------------------------------------------------------------------------
@task(retries=3, retry_delay_seconds=300)
def merge_climate_data(
    normalized_paths: List[str],
) -> str:
    """
    Merge the normalized climate datasets into one unified output (Parquet).
    """
    logger = get_run_logger()
    logger.info("Merging normalized climate datasets")
    frames = []
    for path in normalized_paths:
        df = pd.read_csv(path)
        frames.append(df)
    if frames:
        unified = pd.concat(frames, ignore_index=True)
    else:
        unified = pd.DataFrame()
    # Write as Parquet
    unified.to_parquet(UNIFIED_OUTPUT, index=False)
    logger.info(f"Unified climate dataset saved to {UNIFIED_OUTPUT}")
    return str(UNIFIED_OUTPUT)


# ---------------------------------------------------------------------------
# Main flow
# ---------------------------------------------------------------------------
@flow(name="climate_data_fusion_pipeline")
def climate_data_fusion_pipeline():
    """
    Fan-out / fan-in pipeline:
    1. Download data from 5 agencies in parallel
    2. Normalize each source independently (parallel)
    3. Merge all normalized outputs into one unified dataset
    """
    # Fan-out: download all sources in parallel
    noaa_future = download_noaa.submit()
    ecmwf_future = download_ecmwf.submit()
    jma_future = download_jma.submit()
    metoffice_future = download_metoffice.submit()
    bom_future = download_bom.submit()

    # Normalize each source (depends on respective download)
    norm_noaa_future = normalize_noaa.submit(noaa_future.result())
    norm_ecmwf_future = normalize_ecmwf.submit(ecmwf_future.result())
    norm_jma_future = normalize_jma.submit(jma_future.result())
    norm_metoffice_future = normalize_metoffice.submit(metoffice_future.result())
    norm_bom_future = normalize_bom.submit(bom_future.result())

    # Gather normalized paths and merge
    normalized_paths = [
        norm_noaa_future.result(),
        norm_ecmwf_future.result(),
        norm_jma_future.result(),
        norm_metoffice_future.result(),
        norm_bom_future.result(),
    ]
    merge_climate_data(normalized_paths)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    # For production deployment, use a schedule:
    # from prefect.deployments import Deployment
    # from prefect.orion.schemas.schedules import CronSchedule
    # Deployment.build_from_flow(
    #     flow=climate_data_fusion_pipeline,
    #     name="daily-climate-fusion",
    #     schedule=CronSchedule(cron="0 0 * * *", timezone="UTC"),
    #     work_queue_name="default",
    # )
    climate_data_fusion_pipeline()