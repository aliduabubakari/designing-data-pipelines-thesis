from dagster import op, job, RetryPolicy
import requests
import pandas as pd
from pathlib import Path
import logging

logger = logging.getLogger(__name__)

# Retry policy as specified: 3 retries with 5-minute delay
retry_policy = RetryPolicy(max_retries=3, delay=300)  # 300 seconds = 5 minutes

# Base directory for outputs
OUTPUT_DIR = Path("/tmp/climate_data_fusion")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# URLs for the five meteorological agencies
URLS = {
    "noaa": "ftp://noaa.gov/weather/stations.csv",
    "ecmwf": "https://ecmwf.int/data/stations.csv",
    "jma": "https://jma.go.jp/weather/stations.csv",
    "metoffice": "https://metoffice.gov.uk/data/stations.csv",
    "bom": "https://bom.gov.au/observations/stations.csv",
}


def _download_csv(url: str, output_path: Path) -> None:
    """Download a CSV file from a URL and save it to the given path."""
    logger.info(f"Downloading from {url} to {output_path}")
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    output_path.write_bytes(response.content)
    logger.info(f"Downloaded {len(response.content)} bytes to {output_path}")


def _normalize_csv(input_path: Path, output_path: Path, source: str) -> None:
    """
    Normalize a raw CSV into a shared target format.
    The target format includes columns: station_id, latitude, longitude, temperature, humidity, pressure, timestamp, source
    """
    logger.info(f"Normalizing {input_path} from source {source}")
    df = pd.read_csv(input_path)

    # Minimal normalization: rename columns if they exist, add source column
    # This is a safe default that works with unknown schemas
    column_mapping = {
        "station": "station_id",
        "lat": "latitude",
        "lon": "longitude",
        "temp": "temperature",
        "humid": "humidity",
        "press": "pressure",
        "time": "timestamp",
    }
    df = df.rename(columns={k: v for k, v in column_mapping.items() if k in df.columns})

    # Ensure required columns exist, fill missing with NaN
    required_columns = ["station_id", "latitude", "longitude", "temperature", "humidity", "pressure", "timestamp"]
    for col in required_columns:
        if col not in df.columns:
            df[col] = None

    df["source"] = source
    df = df[required_columns + ["source"]]
    df.to_csv(output_path, index=False)
    logger.info(f"Normalized data saved to {output_path}, shape={df.shape}")


# --- Download ops ---

@op(retry_policy=retry_policy)
def download_noaa() -> str:
    """Download NOAA weather-station CSV data."""
    output_path = OUTPUT_DIR / "noaa_data.csv"
    _download_csv(URLS["noaa"], output_path)
    return str(output_path)


@op(retry_policy=retry_policy)
def download_ecmwf() -> str:
    """Download ECMWF weather-station CSV data."""
    output_path = OUTPUT_DIR / "ecmwf_data.csv"
    _download_csv(URLS["ecmwf"], output_path)
    return str(output_path)


@op(retry_policy=retry_policy)
def download_jma() -> str:
    """Download JMA weather-station CSV data."""
    output_path = OUTPUT_DIR / "jma_data.csv"
    _download_csv(URLS["jma"], output_path)
    return str(output_path)


@op(retry_policy=retry_policy)
def download_metoffice() -> str:
    """Download MetOffice weather-station CSV data."""
    output_path = OUTPUT_DIR / "metoffice_data.csv"
    _download_csv(URLS["metoffice"], output_path)
    return str(output_path)


@op(retry_policy=retry_policy)
def download_bom() -> str:
    """Download BOM weather-station CSV data."""
    output_path = OUTPUT_DIR / "bom_data.csv"
    _download_csv(URLS["bom"], output_path)
    return str(output_path)


# --- Normalize ops ---

@op(retry_policy=retry_policy)
def normalize_noaa(input_path: str) -> str:
    """Normalize NOAA data into the shared target format."""
    output_path = OUTPUT_DIR / "normalized_noaa_data.csv"
    _normalize_csv(Path(input_path), output_path, "noaa")
    return str(output_path)


@op(retry_policy=retry_policy)
def normalize_ecmwf(input_path: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    output_path = OUTPUT_DIR / "normalized_ecmwf_data.csv"
    _normalize_csv(Path(input_path), output_path, "ecmwf")
    return str(output_path)


@op(retry_policy=retry_policy)
def normalize_jma(input_path: str) -> str:
    """Normalize JMA data into the shared target format."""
    output_path = OUTPUT_DIR / "normalized_jma_data.csv"
    _normalize_csv(Path(input_path), output_path, "jma")
    return str(output_path)


@op(retry_policy=retry_policy)
def normalize_metoffice(input_path: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    output_path = OUTPUT_DIR / "normalized_metoffice_data.csv"
    _normalize_csv(Path(input_path), output_path, "metoffice")
    return str(output_path)


@op(retry_policy=retry_policy)
def normalize_bom(input_path: str) -> str:
    """Normalize BOM data into the shared target format."""
    output_path = OUTPUT_DIR / "normalized_bom_data.csv"
    _normalize_csv(Path(input_path), output_path, "bom")
    return str(output_path)


# --- Merge op ---

@op(retry_policy=retry_policy)
def merge_climate_data(
    noaa_path: str,
    ecmwf_path: str,
    jma_path: str,
    metoffice_path: str,
    bom_path: str,
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    logger.info("Merging normalized climate datasets")
    dfs = []
    for path, source in zip(
        [noaa_path, ecmwf_path, jma_path, metoffice_path, bom_path],
        ["noaa", "ecmwf", "jma", "metoffice", "bom"],
    ):
        df = pd.read_csv(path)
        dfs.append(df)
        logger.info(f"Loaded {source} data: {df.shape}")

    merged = pd.concat(dfs, ignore_index=True)
    output_path = OUTPUT_DIR / "unified_climate_dataset.parquet"
    merged.to_parquet(output_path, index=False)
    logger.info(f"Merged dataset saved to {output_path}, shape={merged.shape}")
    return str(output_path)


# --- Job definition ---

@job
def climate_data_fusion_pipeline():
    """Climate Data Fusion Pipeline: download, normalize, and merge weather station data."""
    # Fan-out: five parallel download branches
    noaa_raw = download_noaa()
    ecmwf_raw = download_ecmwf()
    jma_raw = download_jma()
    metoffice_raw = download_metoffice()
    bom_raw = download_bom()

    # Normalize each source independently
    noaa_norm = normalize_noaa(noaa_raw)
    ecmwf_norm = normalize_ecmwf(ecmwf_raw)
    jma_norm = normalize_jma(jma_raw)
    metoffice_norm = normalize_metoffice(metoffice_raw)
    bom_norm = normalize_bom(bom_raw)

    # Fan-in: merge all normalized datasets
    merge_climate_data(noaa_norm, ecmwf_norm, jma_norm, metoffice_norm, bom_norm)


if __name__ == "__main__":
    climate_data_fusion_pipeline.execute_in_process()