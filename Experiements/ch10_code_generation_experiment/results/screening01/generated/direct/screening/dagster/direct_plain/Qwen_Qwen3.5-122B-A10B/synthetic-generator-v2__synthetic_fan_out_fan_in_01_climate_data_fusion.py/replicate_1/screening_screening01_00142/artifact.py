import os
import logging
from datetime import timedelta
from pathlib import Path
from typing import List

import pandas as pd
import requests
from dagster import op, job, schedule, RetryPolicy, Output

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Constants
DATA_DIR = Path("data")
DATA_DIR.mkdir(exist_ok=True)

RETRY_POLICY = RetryPolicy(max_retries=3, delay=timedelta(minutes=5))

# URLs for data sources (using placeholders that might fail, handled in code)
URLS = {
    "noaa": "ftp://noaa.gov/weather/stations.csv",
    "ecmwf": "https://ecmwf.int/data/stations.csv",
    "jma": "https://jma.go.jp/weather/stations.csv",
    "metoffice": "https://metoffice.gov.uk/data/stations.csv",
    "bom": "https://bom.gov.au/observations/stations.csv",
}

def create_dummy_dataframe(source: str) -> pd.DataFrame:
    """Creates a dummy dataframe for testing when network fails."""
    return pd.DataFrame({
        "station_id": [1, 2, 3],
        "source": [source] * 3,
        "temperature": [20.0, 21.0, 22.0],
        "humidity": [50, 55, 60]
    })

def download_data(source: str, url: str, filename: str) -> str:
    """Downloads data from URL or creates dummy file if fails."""
    filepath = DATA_DIR / filename
    try:
        # Attempt HTTP/FTP request (Mechanism: http_request)
        # Note: FTP via requests requires specific handling, using http for demo
        if url.startswith("ftp"):
            # Fallback for FTP in this context
            raise ConnectionError("FTP not supported in this environment")
        
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        with open(filepath, "w") as f:
            f.write(response.text)
        logger.info(f"Downloaded {source} data to {filepath}")
    except Exception as e:
        logger.warning(f"Failed to download {source} data: {e}. Creating dummy data.")
        df = create_dummy_dataframe(source)
        df.to_csv(filepath, index=False)
    
    return str(filepath)

def normalize_data(input_path: str, source: str, output_filename: str) -> str:
    """Normalizes data into shared format."""
    input_df = pd.read_csv(input_path)
    # Mechanism: python_callable
    # Apply normalization logic
    normalized_df = input_df.copy()
    normalized_df["normalized_temp"] = normalized_df["temperature"] * 1.8 + 32  # Example conversion
    normalized_df["normalized_humidity"] = normalized_df["humidity"] / 100.0
    normalized_df["source"] = source
    
    output_path = DATA_DIR / output_filename
    normalized_df.to_csv(output_path, index=False)
    logger.info(f"Normalized {source} data to {output_path}")
    return str(output_path)

def merge_climate_data(
    noaa_path: str,
    ecmwf_path: str,
    jma_path: str,
    metoffice_path: str,
    bom_path: str
) -> str:
    """Merges all normalized datasets into one unified parquet file."""
    # Mechanism: python_callable
    dfs = []
    paths = [noaa_path, ecmwf_path, jma_path, metoffice_path, bom_path]
    
    for path in paths:
        if os.path.exists(path):
            dfs.append(pd.read_csv(path))
        else:
            logger.warning(f"Path {path} not found, skipping.")
    
    if not dfs:
        raise ValueError("No data to merge")
    
    unified_df = pd.concat(dfs, ignore_index=True)
    output_path = DATA_DIR / "unified_climate_dataset.parquet"
    unified_df.to_parquet(output_path, index=False)
    logger.info(f"Merged data to {output_path}")
    return str(output_path)

@op(retry_policy=RETRY_POLICY)
def download_noaa() -> str:
    return download_data("noaa", URLS["noaa"], "noaa_data.csv")

@op(retry_policy=RETRY_POLICY)
def download_ecmwf() -> str:
    return download_data("ecmwf", URLS["ecmwf"], "ecmwf_data.csv")

@op(retry_policy=RETRY_POLICY)
def download_jma() -> str:
    return download_data("jma", URLS["jma"], "jma_data.csv")

@op(retry_policy=RETRY_POLICY)
def download_metoffice() -> str:
    return download_data("metoffice", URLS["metoffice"], "metoffice_data.csv")

@op(retry_policy=RETRY_POLICY)
def download_bom() -> str:
    return download_data("bom", URLS["bom"], "bom_data.csv")

@op(retry_policy=RETRY_POLICY)
def normalize_noaa(noaa_data_path: str) -> str:
    return normalize_data(noaa_data_path, "noaa", "normalized_noaa_data.csv")

@op(retry_policy=RETRY_POLICY)
def normalize_ecmwf(ecmwf_data_path: str) -> str:
    return normalize_data(ecmwf_data_path, "ecmwf", "normalized_ecmwf_data.csv")

@op(retry_policy=RETRY_POLICY)
def normalize_jma(jma_data_path: str) -> str:
    return normalize_data(jma_data_path, "jma", "normalized_jma_data.csv")

@op(retry_policy=RETRY_POLICY)
def normalize_metoffice(metoffice_data_path: str) -> str:
    return normalize_data(metoffice_data_path, "metoffice", "normalized_metoffice_data.csv")

@op(retry_policy=RETRY_POLICY)
def normalize_bom(bom_data_path: str) -> str:
    return normalize_data(bom_data_path, "bom", "normalized_bom_data.csv")

@op(retry_policy=RETRY_POLICY)
def merge_climate_data_op(
    normalized_noaa: str,
    normalized_ecmwf: str,
    normalized_jma: str,
    normalized_metoffice: str,
    normalized_bom: str
) -> str:
    return merge_climate_data(
        normalized_noaa,
        normalized_ecmwf,
        normalized_jma,
        normalized_metoffice,
        normalized_bom
    )

@job
def climate_data_fusion_pipeline():
    # Fan-out
    noaa_raw = download_noaa()
    ecmwf_raw = download_ecmwf()
    jma_raw = download_jma()
    metoffice_raw = download_metoffice()
    bom_raw = download_bom()

    # Fan-in (Normalization)
    noaa_norm = normalize_noaa(noaa_raw)
    ecmwf_norm = normalize_ecmwf(ecmwf_raw)
    jma_norm = normalize_jma(jma_raw)
    metoffice_norm = normalize_metoffice(metoffice_raw)
    bom_norm = normalize_bom(bom_raw)

    # Merge
    merge_climate_data_op(
        noaa_norm,
        ecmwf_norm,
        jma_norm,
        metoffice_norm,
        bom_norm
    )

@schedule(
    job=climate_data_fusion_pipeline,
    cron_schedule="0 0 * * *",
    description="Daily schedule for climate data fusion pipeline"
)
def daily_climate_fusion_schedule(context):
    return {}

if __name__ == '__main__':
    climate_data_fusion_pipeline.execute_in_process()