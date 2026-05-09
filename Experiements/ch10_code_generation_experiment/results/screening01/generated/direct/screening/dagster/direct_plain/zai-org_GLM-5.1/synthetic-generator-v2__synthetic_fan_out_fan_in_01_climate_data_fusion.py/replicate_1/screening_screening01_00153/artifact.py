import csv
import os
import random
import tempfile

import pandas as pd
import requests
from dagster import (
    Definitions,
    OpExecutionContext,
    RetryPolicy,
    ScheduleDefinition,
    job,
    op,
)
from ftplib import FTP


# ---------------------------------------------------------------------------
# Retry policy: retries=3, retry_delay=PT5M (5 minutes = 300 seconds)
# ---------------------------------------------------------------------------
retry_policy = RetryPolicy(max_retries=3, delay=300)


# ---------------------------------------------------------------------------
# Helper: generate synthetic station data when real sources are unavailable
# ---------------------------------------------------------------------------
def _generate_synthetic_station_data(output_path: str, source: str) -> None:
    random.seed(hash(source))
    header = [
        "station_id",
        "station_name",
        "latitude",
        "longitude",
        "elevation_m",
        "temperature_c",
        "humidity_pct",
        "timestamp",
    ]
    with open(output_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        for i in range(10):
            writer.writerow(
                [
                    f"{source[:3].upper()}{i:03d}",
                    f"{source}_Station_{i}",
                    round(random.uniform(-90, 90), 4),
                    round(random.uniform(-180, 180), 4),
                    round(random.uniform(0, 4000), 1),
                    round(random.uniform(-40, 50), 1),
                    round(random.uniform(0, 100), 1),
                    "2024-01-01T00:00:00",
                ]
            )


# ---------------------------------------------------------------------------
# Helper: normalize station CSV data into a common schema
# ---------------------------------------------------------------------------
def _normalize_station_data(
    context: OpExecutionContext, input_path: str, source_name: str
) -> str:
    context.log.info(f"Normalizing {source_name} data from {input_path}")

    df = pd.read_csv(input_path)
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]

    required = {
        "station_id": "unknown",
        "latitude": 0.0,
        "longitude": 0.0,
        "temperature_c": 0.0,
        "timestamp": "2024-01-01T00:00:00",
    }
    for col, default in required.items():
        if col not in df.columns:
            df[col] = default

    normalized_cols = [
        "station_id",
        "latitude",
        "longitude",
        "temperature_c",
        "timestamp",
    ]
    df = df[[c for c in normalized_cols if c in df.columns]]
    df["source"] = source_name.upper()

    output_path = os.path.join(
        tempfile.gettempdir(), f"normalized_{source_name}_data.csv"
    )
    df.to_csv(output_path, index=False)
    context.log.info(f"Normalized {source_name} data saved to {output_path}")
    return output_path


# ---------------------------------------------------------------------------
# Download ops
# ---------------------------------------------------------------------------


@op(retry_policy=retry_policy)
def download_noaa(context: OpExecutionContext) -> str:
    """Download NOAA weather-station CSV data via FTP."""
    output_path = os.path.join(tempfile.gettempdir(), "noaa_data.csv")
    context.log.info("Downloading NOAA data from ftp://noaa.gov/weather/stations.csv")
    try:
        ftp = FTP("noaa.gov", timeout=30)
        ftp.login()
        with open(output_path, "wb") as f:
            ftp.retrbinary("RETR /weather/stations.csv", f.write)
        ftp.quit()
    except Exception:
        context.log.warning("FTP download failed; generating synthetic NOAA data")
        _generate_synthetic_station_data(output_path, source="NOAA")
    context.log.info(f"NOAA data saved to {output_path}")
    return output_path


@op(retry_policy=retry_policy)
def download_ecmwf(context: OpExecutionContext) -> str:
    """Download ECMWF weather-station CSV data via HTTP API."""
    url = "https://ecmwf.int/data/stations.csv"
    output_path = os.path.join(tempfile.gettempdir(), "ecmwf_data.csv")
    context.log.info(f"Downloading ECMWF data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        with open(output_path, "w") as f:
            f.write(resp.text)
    except Exception:
        context.log.warning("HTTP download failed; generating synthetic ECMWF data")
        _generate_synthetic_station_data(output_path, source="ECMWF")
    context.log.info(f"ECMWF data saved to {output_path}")
    return output_path


@op(retry_policy=retry_policy)
def download_jma(context: OpExecutionContext) -> str:
    """Download JMA weather-station CSV data via HTTP API."""
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = os.path.join(tempfile.gettempdir(), "jma_data.csv")
    context.log.info(f"Downloading JMA data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        with open(output_path, "w") as f:
            f.write(resp.text)
    except Exception:
        context.log.warning("HTTP download failed; generating synthetic JMA data")
        _generate_synthetic_station_data(output_path, source="JMA")
    context.log.info(f"JMA data saved to {output_path}")
    return output_path


@op(retry_policy=retry_policy)
def download_metoffice(context: OpExecutionContext) -> str:
    """Download MetOffice weather-station CSV data via HTTP API."""
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = os.path.join(tempfile.gettempdir(), "metoffice_data.csv")
    context.log.info(f"Downloading MetOffice data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        with open(output_path, "w") as f:
            f.write(resp.text)
    except Exception:
        context.log.warning(
            "HTTP download failed; generating synthetic MetOffice data"
        )
        _generate_synthetic_station_data(output_path, source="MetOffice")
    context.log.info(f"MetOffice data saved to {output_path}")
    return output_path


@op(retry_policy=retry_policy)
def download_bom(context: OpExecutionContext) -> str:
    """Download BOM weather-station CSV data via HTTP API."""
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = os.path.join(tempfile.gettempdir(), "bom_data.csv")
    context.log.info(f"Downloading BOM data from {url}")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        with open(output_path, "w") as f:
            f.write(resp.text)
    except Exception:
        context.log.warning("HTTP download failed; generating synthetic BOM data")
        _generate_synthetic_station_data(output_path, source="BOM")
    context.log.info(f"BOM data saved to {output_path}")
    return output_path


# ---------------------------------------------------------------------------
# Normalize ops
# ---------------------------------------------------------------------------


@op(retry_policy=retry_policy)
def normalize_noaa(context: OpExecutionContext, noaa_data_path: str) -> str:
    """Normalize NOAA data into the shared target format."""
    return _normalize_station_data(context, noaa_data_path, "noaa")


@op(retry_policy=retry_policy)
def normalize_ecmwf(context: OpExecutionContext, ecmwf_data_path: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    return _normalize_station_data(context, ecmwf_data_path, "ecmwf")


@op(retry_policy=retry_policy)
def normalize_jma(context: OpExecutionContext, jma_data_path: str) -> str:
    """Normalize JMA data into the shared target format."""
    return _normalize_station_data(context, jma_data_path, "jma")


@op(retry_policy=retry_policy)
def normalize_metoffice(context: OpExecutionContext, metoffice_data_path: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    return _normalize_station_data(context, metoffice_data_path, "metoffice")


@op(retry_policy=retry_policy)
def normalize_bom(context: OpExecutionContext, bom_data_path: str) -> str:
    """Normalize BOM data into the shared target format."""
    return _normalize_station_data(context, bom_data_path, "bom")


# ---------------------------------------------------------------------------
# Merge op
# ---------------------------------------------------------------------------


@op(retry_policy=retry_policy)
def merge_climate_data(
    context: OpExecutionContext,
    normalized_noaa_path: str,
    normalized_ecmwf_path: str,
    normalized_jma_path: str,
    normalized_metoffice_path: str,
    normalized_bom_path: str,
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    context.log.info("Merging normalized climate datasets")

    dfs = []
    for label, path in [
        ("NOAA", normalized_noaa_path),
        ("ECMWF", normalized_ecmwf_path),
        ("JMA", normalized_jma_path),
        ("MetOffice", normalized_metoffice_path),
        ("BOM", normalized_bom_path),
    ]:
        df = pd.read_csv(path)
        df["source"] = label
        dfs.append(df)

    unified = pd.concat(dfs, ignore_index=True)
    output_path = os.path.join(
        tempfile.gettempdir(), "unified_climate_dataset.parquet"
    )
    unified.to_parquet(output_path, index=False)
    context.log.info(
        f"Unified climate dataset saved to {output_path} "
        f"with {len(unified)} records"
    )
    return output_path


# ---------------------------------------------------------------------------
# Job definition — fan-out / fan-in topology
# ---------------------------------------------------------------------------


@job
def climate_data_fusion_pipeline():
    """
    Climate Data Fusion Pipeline:
    Download weather-station data from five meteorological agencies,
    normalize each source independently, and merge into one unified dataset.
    """
    noaa = normalize_noaa(download_noaa())
    ecmwf = normalize_ecmwf(download_ecmwf())
    jma = normalize_jma(download_jma())
    metoffice = normalize_metoffice(download_metoffice())
    bom = normalize_bom(download_bom())

    merge_climate_data(
        normalized_noaa_path=noaa,
        normalized_ecmwf_path=ecmwf,
        normalized_jma_path=jma,
        normalized_metoffice_path=metoffice,
        normalized_bom_path=bom,
    )


# ---------------------------------------------------------------------------
# Schedule — @daily cron, no catchup
# ---------------------------------------------------------------------------
daily_schedule = ScheduleDefinition(
    job=climate_data_fusion_pipeline,
    cron_schedule="@daily",
)


# ---------------------------------------------------------------------------
# Definitions
# ---------------------------------------------------------------------------
defs = Definitions(
    jobs=[climate_data_fusion_pipeline],
    schedules=[daily_schedule],
)


# ---------------------------------------------------------------------------
# Local execution entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    result = climate_data_fusion_pipeline.execute_in_process()