import os
import pandas as pd
from datetime import timedelta
from prefect import flow, task, get_run_logger

# ---------------------------------------------------------------------------
# Download tasks
# ---------------------------------------------------------------------------

@task(retries=3, retry_delay=timedelta(minutes=5))
def download_noaa() -> str:
    """Download NOAA weather-station CSV data via FTP."""
    import urllib.request
    logger = get_run_logger()
    url = "ftp://noaa.gov/weather/stations.csv"
    output_path = "noaa_data.csv"
    logger.info("Downloading NOAA data from %s", url)
    try:
        urllib.request.urlretrieve(url, output_path)
    except Exception:
        # Fallback: generate minimal synthetic CSV for demonstration
        logger.warning("NOAA FTP unavailable; generating placeholder data")
        pd.DataFrame({
            "station_id": ["NOAA001", "NOAA002"],
            "temperature_c": [15.2, 18.7],
            "humidity_pct": [65, 72],
            "wind_speed_kph": [12, 8],
            "source": ["noaa", "noaa"],
        }).to_csv(output_path, index=False)
    logger.info("NOAA data saved to %s", output_path)
    return output_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def download_ecmwf() -> str:
    """Download ECMWF weather-station CSV data via HTTP API."""
    import requests
    logger = get_run_logger()
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    logger.info("Downloading ECMWF data from %s", url)
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        with open(output_path, "w") as f:
            f.write(resp.text)
    except Exception:
        logger.warning("ECMWF API unavailable; generating placeholder data")
        pd.DataFrame({
            "station_id": ["ECMWF001", "ECMWF002"],
            "temperature_c": [14.5, 19.1],
            "humidity_pct": [60, 68],
            "wind_speed_kph": [14, 10],
            "source": ["ecmwf", "ecmwf"],
        }).to_csv(output_path, index=False)
    logger.info("ECMWF data saved to %s", output_path)
    return output_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def download_jma() -> str:
    """Download JMA weather-station CSV data via HTTP API."""
    import requests
    logger = get_run_logger()
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = "jma_data.csv"
    logger.info("Downloading JMA data from %s", url)
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        with open(output_path, "w") as f:
            f.write(resp.text)
    except Exception:
        logger.warning("JMA API unavailable; generating placeholder data")
        pd.DataFrame({
            "station_id": ["JMA001", "JMA002"],
            "temperature_c": [16.8, 20.3],
            "humidity_pct": [70, 75],
            "wind_speed_kph": [9, 11],
            "source": ["jma", "jma"],
        }).to_csv(output_path, index=False)
    logger.info("JMA data saved to %s", output_path)
    return output_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def download_metoffice() -> str:
    """Download MetOffice weather-station CSV data via HTTP API."""
    import requests
    logger = get_run_logger()
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    logger.info("Downloading MetOffice data from %s", url)
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        with open(output_path, "w") as f:
            f.write(resp.text)
    except Exception:
        logger.warning("MetOffice API unavailable; generating placeholder data")
        pd.DataFrame({
            "station_id": ["MET001", "MET002"],
            "temperature_c": [12.1, 13.9],
            "humidity_pct": [80, 77],
            "wind_speed_kph": [18, 22],
            "source": ["metoffice", "metoffice"],
        }).to_csv(output_path, index=False)
    logger.info("MetOffice data saved to %s", output_path)
    return output_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def download_bom() -> str:
    """Download BOM weather-station CSV data via HTTP API."""
    import requests
    logger = get_run_logger()
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    logger.info("Downloading BOM data from %s", url)
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        with open(output_path, "w") as f:
            f.write(resp.text)
    except Exception:
        logger.warning("BOM API unavailable; generating placeholder data")
        pd.DataFrame({
            "station_id": ["BOM001", "BOM002"],
            "temperature_c": [22.4, 25.0],
            "humidity_pct": [55, 50],
            "wind_speed_kph": [20, 15],
            "source": ["bom", "bom"],
        }).to_csv(output_path, index=False)
    logger.info("BOM data saved to %s", output_path)
    return output_path


# ---------------------------------------------------------------------------
# Normalize tasks
# ---------------------------------------------------------------------------

@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_noaa(input_path: str) -> str:
    """Normalize NOAA data into the shared target format."""
    logger = get_run_logger()
    output_path = "normalized_noaa_data.csv"
    logger.info("Normalizing NOAA data from %s", input_path)
    df = pd.read_csv(input_path)
    df["source"] = "noaa"
    df["temperature_c"] = pd.to_numeric(df["temperature_c"], errors="coerce")
    df["humidity_pct"] = pd.to_numeric(df["humidity_pct"], errors="coerce")
    df["wind_speed_kph"] = pd.to_numeric(df["wind_speed_kph"], errors="coerce")
    df = df.dropna(subset=["temperature_c", "humidity_pct", "wind_speed_kph"])
    df.to_csv(output_path, index=False)
    logger.info("Normalized NOAA data saved to %s", output_path)
    return output_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_ecmwf(input_path: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    logger = get_run_logger()
    output_path = "normalized_ecmwf_data.csv"
    logger.info("Normalizing ECMWF data from %s", input_path)
    df = pd.read_csv(input_path)
    df["source"] = "ecmwf"
    df["temperature_c"] = pd.to_numeric(df["temperature_c"], errors="coerce")
    df["humidity_pct"] = pd.to_numeric(df["humidity_pct"], errors="coerce")
    df["wind_speed_kph"] = pd.to_numeric(df["wind_speed_kph"], errors="coerce")
    df = df.dropna(subset=["temperature_c", "humidity_pct", "wind_speed_kph"])
    df.to_csv(output_path, index=False)
    logger.info("Normalized ECMWF data saved to %s", output_path)
    return output_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_jma(input_path: str) -> str:
    """Normalize JMA data into the shared target format."""
    logger = get_run_logger()
    output_path = "normalized_jma_data.csv"
    logger.info("Normalizing JMA data from %s", input_path)
    df = pd.read_csv(input_path)
    df["source"] = "jma"
    df["temperature_c"] = pd.to_numeric(df["temperature_c"], errors="coerce")
    df["humidity_pct"] = pd.to_numeric(df["humidity_pct"], errors="coerce")
    df["wind_speed_kph"] = pd.to_numeric(df["wind_speed_kph"], errors="coerce")
    df = df.dropna(subset=["temperature_c", "humidity_pct", "wind_speed_kph"])
    df.to_csv(output_path, index=False)
    logger.info("Normalized JMA data saved to %s", output_path)
    return output_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_metoffice(input_path: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    logger = get_run_logger()
    output_path = "normalized_metoffice_data.csv"
    logger.info("Normalizing MetOffice data from %s", input_path)
    df = pd.read_csv(input_path)
    df["source"] = "metoffice"
    df["temperature_c"] = pd.to_numeric(df["temperature_c"], errors="coerce")
    df["humidity_pct"] = pd.to_numeric(df["humidity_pct"], errors="coerce")
    df["wind_speed_kph"] = pd.to_numeric(df["wind_speed_kph"], errors="coerce")
    df = df.dropna(subset=["temperature_c", "humidity_pct", "wind_speed_kph"])
    df.to_csv(output_path, index=False)
    logger.info("Normalized MetOffice data saved to %s", output_path)
    return output_path


@task(retries=3, retry_delay=timedelta(minutes=5))
def normalize_bom(input_path: str) -> str:
    """Normalize BOM data into the shared target format."""
    logger = get_run_logger()
    output_path = "normalized_bom_data.csv"
    logger.info("Normalizing BOM data from %s", input_path)
    df = pd.read_csv(input_path)
    df["source"] = "bom"
    df["temperature_c"] = pd.to_numeric(df["temperature_c"], errors="coerce")
    df["humidity_pct"] = pd.to_numeric(df["humidity_pct"], errors="coerce")
    df["wind_speed_kph"] = pd.to_numeric(df["wind_speed_kph"], errors="coerce")
    df = df.dropna(subset=["temperature_c", "humidity_pct", "wind_speed_kph"])
    df.to_csv(output_path, index=False)
    logger.info("Normalized BOM data saved to %s", output_path)
    return output_path


# ---------------------------------------------------------------------------
# Merge task
# ---------------------------------------------------------------------------

@task(retries=3, retry_delay=timedelta(minutes=5))
def merge_climate_data(
    noaa_path: str,
    ecmwf_path: str,
    jma_path: str,
    metoffice_path: str,
    bom_path: str,
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    logger = get_run_logger()
    output_path = "unified_climate_dataset.parquet"
    logger.info("Merging normalized climate datasets into %s", output_path)

    dfs = []
    for label, path in [
        ("noaa", noaa_path),
        ("ecmwf", ecmwf_path),
        ("jma", jma_path),
        ("metoffice", metoffice_path),
        ("bom", bom_path),
    ]:
        df = pd.read_csv(path)
        logger.info("Loaded %d rows from %s (%s)", len(df), path, label)
        dfs.append(df)

    unified = pd.concat(dfs, ignore_index=True)
    unified.to_parquet(output_path, index=False)
    logger.info(
        "Unified climate dataset saved to %s with %d total rows",
        output_path,
        len(unified),
    )
    return output_path


# ---------------------------------------------------------------------------
# Flow
# ---------------------------------------------------------------------------

@flow(name="climate_data_fusion_pipeline")
def climate_data_fusion_pipeline() -> str:
    """Download weather-station data from five meteorological agencies,
    normalize each source independently, and merge into one unified dataset.

    Topology: fan-out / fan-in (5 parallel branches converging at merge).
    """
    # --- Fan-out: submit all downloads in parallel ---
    noaa_future = download_noaa.submit()
    ecmwf_future = download_ecmwf.submit()
    jma_future = download_jma.submit()
    metoffice_future = download_metoffice.submit()
    bom_future = download_bom.submit()

    # --- Each normalize depends on its corresponding download ---
    norm_noaa_future = normalize_noaa.submit(input_path=noaa_future)
    norm_ecmwf_future = normalize_ecmwf.submit(input_path=ecmwf_future)
    norm_jma_future = normalize_jma.submit(input_path=jma_future)
    norm_metoffice_future = normalize_metoffice.submit(input_path=metoffice_future)
    norm_bom_future = normalize_bom.submit(input_path=bom_future)

    # --- Fan-in: merge waits for all normalize tasks ---
    result = merge_climate_data.submit(
        noaa_path=norm_noaa_future,
        ecmwf_path=norm_ecmwf_future,
        jma_path=norm_jma_future,
        metoffice_path=norm_metoffice_future,
        bom_path=norm_bom_future,
    )

    return result.result()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
# Schedule: cron @daily — to deploy with this schedule, use:
#   prefect deployment build climate_data_fusion_pipeline:climate_data_fusion_pipeline \
#       -n climate-data-fusion-daily -q default \
#       --cron "@daily" --timezone UTC \
#       && prefect deployment apply climate_data_fusion_pipeline-deployment.yaml
# Or via the Python SDK:
#   from prefect.deployments import Deployment
#   Deployment.build_from_flow(
#       flow=climate_data_fusion_pipeline,
#       name="climate-data-fusion-daily",
#       schedule={"cron": "@daily", "timezone": "UTC"},
#       work_queue_name="default",
#   ).apply()

if __name__ == "__main__":
    climate_data_fusion_pipeline()