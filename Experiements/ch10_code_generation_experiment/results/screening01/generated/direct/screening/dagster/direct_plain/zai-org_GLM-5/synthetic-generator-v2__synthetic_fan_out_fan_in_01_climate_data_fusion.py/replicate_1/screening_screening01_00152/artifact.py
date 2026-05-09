"""
Climate Data Fusion Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion.py
Name: climate_data_fusion_pipeline
Purpose: Download weather-station data from five meteorological agencies, normalize each
         source independently, and merge the normalized outputs into one unified climate dataset.
"""

from dagster import (
    job,
    op,
    OpExecutionContext,
    RetryPolicy,
    ScheduleDefinition,
    Definitions,
)
import os

# Constants for file paths and URLs
DATA_DIR = "/tmp/climate_data"
NOAA_FTP_URL = "ftp://noaa.gov/weather/stations.csv"
ECMWF_API_URL = "https://ecmwf.int/data/stations.csv"
JMA_API_URL = "https://jma.go.jp/weather/stations.csv"
METOFFICE_API_URL = "https://metoffice.gov.uk/data/stations.csv"
BOM_API_URL = "https://bom.gov.au/observations/stations.csv"

# Retry policy: 3 retries with 5 minute delay (PT5M = 300 seconds)
DEFAULT_RETRY_POLICY = RetryPolicy(
    max_retries=3,
    delay=300,
)


def ensure_data_dir():
    """Ensure the data directory exists."""
    os.makedirs(DATA_DIR, exist_ok=True)


def simulate_download(url: str, output_path: str, source_name: str) -> str:
    """
    Simulate downloading data from a URL.
    In production, use ftplib for FTP or requests library for HTTP.
    """
    ensure_data_dir()
    with open(output_path, 'w') as f:
        f.write(f"# Downloaded from {url}\n")
        f.write("station_id,temp_c,humidity_pct,pressure_hpa,obs_time\n")
        f.write(f"{source_name}001,25.5,65.2,1013.2,2024-01-01T00:00:00Z\n")
        f.write(f"{source_name}002,22.3,70.1,1015.5,2024-01-01T01:00:00Z\n")
    return output_path


def normalize_data(input_path: str, output_path: str, source_name: str) -> str:
    """
    Normalize data into the shared target format.
    In production, apply actual data transformations and schema alignment.
    """
    ensure_data_dir()
    with open(input_path, 'r') as infile, open(output_path, 'w') as outfile:
        lines = infile.readlines()
        outfile.write(f"# Normalized {source_name} data\n")
        outfile.write("station_id,temp_c,humidity_pct,pressure_hpa,obs_time\n")
        for line in lines[2:]:
            if line.strip():
                outfile.write(line)
    return output_path


# Download Ops - Fan-out entry points

@op(retry_policy=DEFAULT_RETRY_POLICY)
def download_noaa(context: OpExecutionContext) -> str:
    """Download NOAA weather-station CSV data via FTP."""
    output_path = os.path.join(DATA_DIR, "noaa_data.csv")
    context.log.info(f"Downloading NOAA data from {NOAA_FTP_URL}")
    result = simulate_download(NOAA_FTP_URL, output_path, "NOAA")
    context.log.info(f"NOAA data saved to {result}")
    return result


@op(retry_policy=DEFAULT_RETRY_POLICY)
def download_ecmwf(context: OpExecutionContext) -> str:
    """Download ECMWF weather-station CSV data via HTTP API."""
    output_path = os.path.join(DATA_DIR, "ecmwf_data.csv")
    context.log.info(f"Downloading ECMWF data from {ECMWF_API_URL}")
    result = simulate_download(ECMWF_API_URL, output_path, "ECMWF")
    context.log.info(f"ECMWF data saved to {result}")
    return result


@op(retry_policy=DEFAULT_RETRY_POLICY)
def download_jma(context: OpExecutionContext) -> str:
    """Download JMA weather-station CSV data via HTTP API."""
    output_path = os.path.join(DATA_DIR, "jma_data.csv")
    context.log.info(f"Downloading JMA data from {JMA_API_URL}")
    result = simulate_download(JMA_API_URL, output_path, "JMA")
    context.log.info(f"JMA data saved to {result}")
    return result


@op(retry_policy=DEFAULT_RETRY_POLICY)
def download_metoffice(context: OpExecutionContext) -> str:
    """Download MetOffice weather-station CSV data via HTTP API."""
    output_path = os.path.join(DATA_DIR, "metoffice_data.csv")
    context.log.info(f"Downloading MetOffice data from {METOFFICE_API_URL}")
    result = simulate_download(METOFFICE_API_URL, output_path, "METOFFICE")
    context.log.info(f"MetOffice data saved to {result}")
    return result


@op(retry_policy=DEFAULT_RETRY_POLICY)
def download_bom(context: OpExecutionContext) -> str:
    """Download BOM weather-station CSV data via HTTP API."""
    output_path = os.path.join(DATA_DIR, "bom_data.csv")
    context.log.info(f"Downloading BOM data from {BOM_API_URL}")
    result = simulate_download(BOM_API_URL, output_path, "BOM")
    context.log.info(f"BOM data saved to {result}")
    return result


# Normalize Ops - Parallel processing after respective downloads

@op(retry_policy=DEFAULT_RETRY_POLICY)
def normalize_noaa(context: OpExecutionContext, noaa_data_path: str) -> str:
    """Normalize NOAA data into the shared target format."""
    output_path = os.path.join(DATA_DIR, "normalized_noaa_data.csv")
    context.log.info(f"Normalizing NOAA data from {noaa_data_path}")
    result = normalize_data(noaa_data_path, output_path, "NOAA")
    context.log.info(f"Normalized NOAA data saved to {result}")
    return result


@op(retry_policy=DEFAULT_RETRY_POLICY)
def normalize_ecmwf(context: OpExecutionContext, ecmwf_data_path: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    output_path = os.path.join(DATA_DIR, "normalized_ecmwf_data.csv")
    context.log.info(f"Normalizing ECMWF data from {ecmwf_data_path}")
    result = normalize_data(ecmwf_data_path, output_path, "ECMWF")
    context.log.info(f"Normalized ECMWF data saved to {result}")
    return result


@op(retry_policy=DEFAULT_RETRY_POLICY)
def normalize_jma(context: OpExecutionContext, jma_data_path: str) -> str:
    """Normalize JMA data into the shared target format."""
    output_path = os.path.join(DATA_DIR, "normalized_jma_data.csv")
    context.log.info(f"Normalizing JMA data from {jma_data_path}")
    result = normalize_data(jma_data_path, output_path, "JMA")
    context.log.info(f"Normalized JMA data saved to {result}")
    return result


@op(retry_policy=DEFAULT_RETRY_POLICY)
def normalize_metoffice(context: OpExecutionContext, metoffice_data_path: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    output_path = os.path.join(DATA_DIR, "normalized_metoffice_data.csv")
    context.log.info(f"Normalizing MetOffice data from {metoffice_data_path}")
    result = normalize_data(metoffice_data_path, output_path, "METOFFICE")
    context.log.info(f"Normalized MetOffice data saved to {result}")
    return result


@op(retry_policy=DEFAULT_RETRY_POLICY)
def normalize_bom(context: OpExecutionContext, bom_data_path: str) -> str:
    """Normalize BOM data into the shared target format."""
    output_path = os.path.join(DATA_DIR, "normalized_bom_data.csv")
    context.log.info(f"Normalizing BOM data from {bom_data_path}")
    result = normalize_data(bom_data_path, output_path, "BOM")
    context.log.info(f"Normalized BOM data saved to {result}")
    return result


# Merge Op - Fan-in convergence point

@op(retry_policy=DEFAULT_RETRY_POLICY)
def merge_climate_data(
    context: OpExecutionContext,
    normalized_noaa_path: str,
    normalized_ecmwf_path: str,
    normalized_jma_path: str,
    normalized_metoffice_path: str,
    normalized_bom_path: str,
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    output_path = os.path.join(DATA_DIR, "unified_climate_dataset.parquet")
    context.log.info("Merging normalized climate datasets")

    ensure_data_dir()

    all_paths = [
        (normalized_noaa_path, "NOAA"),
        (normalized_ecmwf_path, "ECMWF"),
        (normalized_jma_path, "JMA"),
        (normalized_metoffice_path, "METOFFICE"),
        (normalized_bom_path, "BOM"),
    ]

    with open(output_path, 'w') as outfile:
        outfile.write("# Unified Climate Dataset\n")
        outfile.write("source,station_id,temp_c,humidity_pct,pressure_hpa,obs_time\n")

        for path, source_name in all_paths:
            if os.path.exists(path):
                with open(path, 'r') as infile:
                    lines = infile.readlines()
                    for line in lines[2:]:
                        if line.strip():
                            outfile.write(f"{source_name},{line}")

    context.log.info(f"Unified climate dataset saved to {output_path}")
    return output_path


@job
def climate_data_fusion_pipeline():
    """
    Climate Data Fusion Pipeline

    Downloads weather-station data from five meteorological agencies,
    normalizes each source independently, and merges the normalized
    outputs into one unified climate dataset.

    Pattern: Fan-out/Fan-in
    - Fan-out: 5 parallel downloads from different sources
    - Parallel normalize: Each source normalized independently
    - Fan-in: All normalized data merged into unified dataset
    """
    # Fan-out: Download from all sources in parallel (no dependencies between them)
    noaa_data = download_noaa()
    ecmwf_data = download_ecmwf()
    jma_data = download_jma()
    metoffice_data = download_metoffice()
    bom_data = download_bom()

    # Normalize each source (depends on respective download)
    normalized_noaa = normalize_noaa(noaa_data)
    normalized_ecmwf = normalize_ecmwf(ecmwf_data)
    normalized_jma = normalize_jma(jma_data)
    normalized_metoffice = normalize_metoffice(metoffice_data)
    normalized_bom = normalize_bom(bom_data)

    # Fan-in: Merge all normalized datasets (depends on all normalizes)
    merge_climate_data(
        normalized_noaa,
        normalized_ecmwf,
        normalized_jma,
        normalized_metoffice,
        normalized_bom,
    )


# Schedule definition: @daily
daily_schedule = ScheduleDefinition(
    job=climate_data_fusion_pipeline,
    cron_schedule="@daily",
)


# Definitions for Dagster deployment
defs = Definitions(
    jobs=[climate_data_fusion_pipeline],
    schedules=[daily_schedule],
)


if __name__ == '__main__':
    result = climate_data_fusion_pipeline.execute_in_process()
    print("Pipeline execution completed successfully")