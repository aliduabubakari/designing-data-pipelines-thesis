import csv
import os
import tempfile
from datetime import datetime, timedelta
from typing import Dict, List

import requests
from dagster import (
    AssetMaterialization,
    Failure,
    Out,
    Output,
    RetryPolicy,
    job,
    op,
)


# -----------------------------------------------------------------------------
# Helper functions (simulate downloads and normalization)
# -----------------------------------------------------------------------------

def _simulate_download(url: str, output_path: str) -> None:
    """Simulate downloading a CSV file from a given URL."""
    # In a real scenario, this would use requests.get(url, ...)
    # For demonstration, we create a minimal CSV file.
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with open(output_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["station_id", "temperature", "humidity", "timestamp"])
        writer.writerow(["ST001", 22.5, 65, "2024-01-01T00:00:00Z"])
        writer.writerow(["ST002", 18.3, 72, "2024-01-01T01:00:00Z"])


def _simulate_normalize(input_path: str, output_path: str) -> None:
    """Simulate normalizing a CSV file into a shared format."""
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with open(input_path, "r") as infile, open(output_path, "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        writer = csv.writer(outfile)
        writer.writerow(["source", "station_id", "temperature_c", "humidity_pct", "timestamp_utc"])
        for row in reader:
            writer.writerow([
                os.path.basename(input_path).split("_")[0].upper(),
                row["station_id"],
                row["temperature"],
                row["humidity"],
                row["timestamp"],
            ])


def _simulate_merge(input_files: List[str], output_path: str) -> None:
    """Simulate merging multiple normalized CSV files into a Parquet file."""
    # In a real scenario, this would use pandas or pyarrow to write Parquet.
    # For demonstration, we write a combined CSV as a placeholder.
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with open(output_path, "w", newline="") as outfile:
        writer = csv.writer(outfile)
        writer.writerow(["source", "station_id", "temperature_c", "humidity_pct", "timestamp_utc"])
        for input_file in input_files:
            with open(input_file, "r") as infile:
                reader = csv.DictReader(infile)
                for row in reader:
                    writer.writerow([
                        row["source"],
                        row["station_id"],
                        row["temperature_c"],
                        row["humidity_pct"],
                        row["timestamp_utc"],
                    ])


# -----------------------------------------------------------------------------
# Retry policy (3 retries with 5-minute delay)
# -----------------------------------------------------------------------------

retry_policy = RetryPolicy(max_retries=3, delay=timedelta(minutes=5))


# -----------------------------------------------------------------------------
# Download ops
# -----------------------------------------------------------------------------

@op(out=Out(str), retry_policy=retry_policy)
def download_noaa(context) -> str:
    """Download NOAA weather-station CSV data."""
    output_path = os.path.join(tempfile.gettempdir(), "noaa_data.csv")
    _simulate_download("ftp://noaa.gov/weather/stations.csv", output_path)
    context.log.info(f"Downloaded NOAA data to {output_path}")
    yield AssetMaterialization(asset_key="noaa_data.csv", description="Raw NOAA weather data")
    yield Output(output_path)


@op(out=Out(str), retry_policy=retry_policy)
def download_ecmwf(context) -> str:
    """Download ECMWF weather-station CSV data."""
    output_path = os.path.join(tempfile.gettempdir(), "ecmwf_data.csv")
    _simulate_download("https://ecmwf.int/data/stations.csv", output_path)
    context.log.info(f"Downloaded ECMWF data to {output_path}")
    yield AssetMaterialization(asset_key="ecmwf_data.csv", description="Raw ECMWF weather data")
    yield Output(output_path)


@op(out=Out(str), retry_policy=retry_policy)
def download_jma(context) -> str:
    """Download JMA weather-station CSV data."""
    output_path = os.path.join(tempfile.gettempdir(), "jma_data.csv")
    _simulate_download("https://jma.go.jp/weather/stations.csv", output_path)
    context.log.info(f"Downloaded JMA data to {output_path}")
    yield AssetMaterialization(asset_key="jma_data.csv", description="Raw JMA weather data")
    yield Output(output_path)


@op(out=Out(str), retry_policy=retry_policy)
def download_metoffice(context) -> str:
    """Download MetOffice weather-station CSV data."""
    output_path = os.path.join(tempfile.gettempdir(), "metoffice_data.csv")
    _simulate_download("https://metoffice.gov.uk/data/stations.csv", output_path)
    context.log.info(f"Downloaded MetOffice data to {output_path}")
    yield AssetMaterialization(asset_key="metoffice_data.csv", description="Raw MetOffice weather data")
    yield Output(output_path)


@op(out=Out(str), retry_policy=retry_policy)
def download_bom(context) -> str:
    """Download BOM weather-station CSV data."""
    output_path = os.path.join(tempfile.gettempdir(), "bom_data.csv")
    _simulate_download("https://bom.gov.au/observations/stations.csv", output_path)
    context.log.info(f"Downloaded BOM data to {output_path}")
    yield AssetMaterialization(asset_key="bom_data.csv", description="Raw BOM weather data")
    yield Output(output_path)


# -----------------------------------------------------------------------------
# Normalize ops
# -----------------------------------------------------------------------------

@op(out=Out(str), retry_policy=retry_policy)
def normalize_noaa(context, noaa_data: str) -> str:
    """Normalize NOAA data into the shared target format."""
    output_path = os.path.join(tempfile.gettempdir(), "normalized_noaa_data.csv")
    _simulate_normalize(noaa_data, output_path)
    context.log.info(f"Normalized NOAA data to {output_path}")
    yield AssetMaterialization(asset_key="normalized_noaa_data.csv", description="Normalized NOAA data")
    yield Output(output_path)


@op(out=Out(str), retry_policy=retry_policy)
def normalize_ecmwf(context, ecmwf_data: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    output_path = os.path.join(tempfile.gettempdir(), "normalized_ecmwf_data.csv")
    _simulate_normalize(ecmwf_data, output_path)
    context.log.info(f"Normalized ECMWF data to {output_path}")
    yield AssetMaterialization(asset_key="normalized_ecmwf_data.csv", description="Normalized ECMWF data")
    yield Output(output_path)


@op(out=Out(str), retry_policy=retry_policy)
def normalize_jma(context, jma_data: str) -> str:
    """Normalize JMA data into the shared target format."""
    output_path = os.path.join(tempfile.gettempdir(), "normalized_jma_data.csv")
    _simulate_normalize(jma_data, output_path)
    context.log.info(f"Normalized JMA data to {output_path}")
    yield AssetMaterialization(asset_key="normalized_jma_data.csv", description="Normalized JMA data")
    yield Output(output_path)


@op(out=Out(str), retry_policy=retry_policy)
def normalize_metoffice(context, metoffice_data: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    output_path = os.path.join(tempfile.gettempdir(), "normalized_metoffice_data.csv")
    _simulate_normalize(metoffice_data, output_path)
    context.log.info(f"Normalized MetOffice data to {output_path}")
    yield AssetMaterialization(asset_key="normalized_metoffice_data.csv", description="Normalized MetOffice data")
    yield Output(output_path)


@op(out=Out(str), retry_policy=retry_policy)
def normalize_bom(context, bom_data: str) -> str:
    """Normalize BOM data into the shared target format."""
    output_path = os.path.join(tempfile.gettempdir(), "normalized_bom_data.csv")
    _simulate_normalize(bom_data, output_path)
    context.log.info(f"Normalized BOM data to {output_path}")
    yield AssetMaterialization(asset_key="normalized_bom_data.csv", description="Normalized BOM data")
    yield Output(output_path)


# -----------------------------------------------------------------------------
# Merge op
# -----------------------------------------------------------------------------

@op(out=Out(str), retry_policy=retry_policy)
def merge_climate_data(
    context,
    normalized_noaa: str,
    normalized_ecmwf: str,
    normalized_jma: str,
    normalized_metoffice: str,
    normalized_bom: str,
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    output_path = os.path.join(tempfile.gettempdir(), "unified_climate_dataset.parquet")
    input_files = [
        normalized_noaa,
        normalized_ecmwf,
        normalized_jma,
        normalized_metoffice,
        normalized_bom,
    ]
    _simulate_merge(input_files, output_path)
    context.log.info(f"Merged climate data to {output_path}")
    yield AssetMaterialization(asset_key="unified_climate_dataset.parquet", description="Unified climate dataset")
    yield Output(output_path)


# -----------------------------------------------------------------------------
# Job definition
# -----------------------------------------------------------------------------

@job(
    description="Climate Data Fusion Pipeline: fan-out/fan-in pattern for weather data",
    tags={"pipeline": "climate_data_fusion", "schedule": "@daily"},
)
def climate_data_fusion_pipeline():
    # Fan-out: download all sources in parallel
    noaa = download_noaa()
    ecmwf = download_ecmwf()
    jma = download_jma()
    metoffice = download_metoffice()
    bom = download_bom()

    # Normalize each source (depends on its download)
    norm_noaa = normalize_noaa(noaa)
    norm_ecmwf = normalize_ecmwf(ecmwf)
    norm_jma = normalize_jma(jma)
    norm_metoffice = normalize_metoffice(metoffice)
    norm_bom = normalize_bom(bom)

    # Fan-in: merge all normalized outputs
    merge_climate_data(
        normalized_noaa=norm_noaa,
        normalized_ecmwf=norm_ecmwf,
        normalized_jma=norm_jma,
        normalized_metoffice=norm_metoffice,
        normalized_bom=norm_bom,
    )


# -----------------------------------------------------------------------------
# Local execution
# -----------------------------------------------------------------------------

if __name__ == "__main__":
    result = climate_data_fusion_pipeline.execute_in_process()
    print("Pipeline execution completed successfully.")