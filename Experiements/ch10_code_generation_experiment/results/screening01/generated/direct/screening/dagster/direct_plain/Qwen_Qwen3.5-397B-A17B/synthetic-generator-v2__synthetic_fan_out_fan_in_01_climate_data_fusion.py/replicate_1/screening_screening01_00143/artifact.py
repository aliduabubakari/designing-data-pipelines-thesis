import pandas as pd
import requests
from dagster import op, job, RetryPolicy, OpExecutionContext

CLIMATE_RETRY_POLICY = RetryPolicy(max_retries=3, delay=300)

@op(retry_policy=CLIMATE_RETRY_POLICY)
def download_noaa(context: OpExecutionContext):
    """Download NOAA weather-station CSV data via FTP."""
    filename = "noaa_data.csv"
    context.log.info("Downloading data from NOAA FTP...")
    try:
        # Real implementation would use ftplib here
        # ftp = FTP('noaa.gov')
        # ftp.login()
        # ftp.retrbinary('RETR weather/stations.csv', open(filename, 'wb').write)
        # ftp.quit()
        
        # Generating dummy data for executable demonstration
        data = {"station_id": [1, 2, 3], "temp": [20.5, 21.0, 19.8], "source": ["NOAA"] * 3}
        df = pd.DataFrame(data)
        df.to_csv(filename, index=False)
        context.log.info(f"Saved {filename}")
        return df
    except Exception as e:
        context.log.error(f"Failed to download NOAA data: {e}")
        df = pd.DataFrame({"station_id": [1], "temp": [20.0], "source": ["NOAA"]})
        df.to_csv(filename, index=False)
        return df

@op(retry_policy=CLIMATE_RETRY_POLICY)
def download_ecmwf(context: OpExecutionContext):
    """Download ECMWF weather-station CSV data via HTTP API."""
    filename = "ecmwf_data.csv"
    context.log.info("Downloading data from ECMWF API...")
    try:
        # response = requests.get('https://ecmwf.int/data/stations.csv')
        # response.raise_for_status()
        # df = pd.read_csv(io.StringIO(response.text))
        
        # Generating dummy data for executable demonstration
        data = {"station_id": [4, 5, 6], "temp": [18.5, 19.0, 17.8], "source": ["ECMWF"] * 3}
        df = pd.DataFrame(data)
        df.to_csv(filename, index=False)
        context.log.info(f"Saved {filename}")
        return df
    except Exception as e:
        context.log.error(f"Failed to download ECMWF data: {e}")
        df = pd.DataFrame({"station_id": [4], "temp": [18.0], "source": ["ECMWF"]})
        df.to_csv(filename, index=False)
        return df

@op(retry_policy=CLIMATE_RETRY_POLICY)
def download_jma(context: OpExecutionContext):
    """Download JMA weather-station CSV data via HTTP API."""
    filename = "jma_data.csv"
    context.log.info("Downloading data from JMA API...")
    try:
        # response = requests.get('https://jma.go.jp/weather/stations.csv')
        
        # Generating dummy data for executable demonstration
        data = {"station_id": [7, 8, 9], "temp": [22.5, 23.0, 21.8], "source": ["JMA"] * 3}
        df = pd.DataFrame(data)
        df.to_csv(filename, index=False)
        context.log.info(f"Saved {filename}")
        return df
    except Exception as e:
        context.log.error(f"Failed to download JMA data: {e}")
        df = pd.DataFrame({"station_id": [7], "temp": [22.0], "source": ["JMA"]})
        df.to_csv(filename, index=False)
        return df

@op(retry_policy=CLIMATE_RETRY_POLICY)
def download_metoffice(context: OpExecutionContext):
    """Download MetOffice weather-station CSV data via HTTP API."""
    filename = "metoffice_data.csv"
    context.log.info("Downloading data from MetOffice API...")
    try:
        # response = requests.get('https://metoffice.gov.uk/data/stations.csv')
        
        # Generating dummy data for executable demonstration
        data = {"station_id": [10, 11, 12], "temp": [15.5, 16.0, 14.8], "source": ["MetOffice"] * 3}
        df = pd.DataFrame(data)
        df.to_csv(filename, index=False)
        context.log.info(f"Saved {filename}")
        return df
    except Exception as e:
        context.log.error(f"Failed to download MetOffice data: {e}")
        df = pd.DataFrame({"station_id": [10], "temp": [15.0], "source": ["MetOffice"]})
        df.to_csv(filename, index=False)
        return df

@op(retry_policy=CLIMATE_RETRY_POLICY)
def download_bom(context: OpExecutionContext):
    """Download BOM weather-station CSV data via HTTP API."""
    filename = "bom_data.csv"
    context.log.info("Downloading data from BOM API...")
    try:
        # response = requests.get('https://bom.gov.au/observations/stations.csv')
        
        # Generating dummy data for executable demonstration
        data = {"station_id": [13, 14, 15], "temp": [25.5, 26.0, 24.8], "source": ["BOM"] * 3}
        df = pd.DataFrame(data)
        df.to_csv(filename, index=False)
        context.log.info(f"Saved {filename}")
        return df
    except Exception as e:
        context.log.error(f"Failed to download BOM data: {e}")
        df = pd.DataFrame({"station_id": [13], "temp": [25.0], "source": ["BOM"]})
        df.to_csv(filename, index=False)
        return df

@op(retry_policy=CLIMATE_RETRY_POLICY)
def normalize_noaa(context: OpExecutionContext, raw_data: pd.DataFrame):
    """Normalize NOAA data into the shared target format."""
    filename = "normalized_noaa_data.csv"
    context.log.info("Normalizing NOAA data...")
    normalized = raw_data.rename(columns={"temp": "temperature_celsius"})
    normalized.to_csv(filename, index=False)
    return normalized

@op(retry_policy=CLIMATE_RETRY_POLICY)
def normalize_ecmwf(context: OpExecutionContext, raw_data: pd.DataFrame):
    """Normalize ECMWF data into the shared target format."""
    filename = "normalized_ecmwf_data.csv"
    context.log.info("Normalizing ECMWF data...")
    normalized = raw_data.rename(columns={"temp": "temperature_celsius"})
    normalized.to_csv(filename, index=False)
    return normalized

@op(retry_policy=CLIMATE_RETRY_POLICY)
def normalize_jma(context: OpExecutionContext, raw_data: pd.DataFrame):
    """Normalize JMA data into the shared target format."""
    filename = "normalized_jma_data.csv"
    context.log.info("Normalizing JMA data...")
    normalized = raw_data.rename(columns={"temp": "temperature_celsius"})
    normalized.to_csv(filename, index=False)
    return normalized

@op(retry_policy=CLIMATE_RETRY_POLICY)
def normalize_metoffice(context: OpExecutionContext, raw_data: pd.DataFrame):
    """Normalize MetOffice data into the shared target format."""
    filename = "normalized_metoffice_data.csv"
    context.log.info("Normalizing MetOffice data...")
    normalized = raw_data.rename(columns={"temp": "temperature_celsius"})
    normalized.to_csv(filename, index=False)
    return normalized

@op(retry_policy=CLIMATE_RETRY_POLICY)
def normalize_bom(context: OpExecutionContext, raw_data: pd.DataFrame):
    """Normalize BOM data into the shared target format."""
    filename = "normalized_bom_data.csv"
    context.log.info("Normalizing BOM data...")
    normalized = raw_data.rename(columns={"temp": "temperature_celsius"})
    normalized.to_csv(filename, index=False)
    return normalized

@op(retry_policy=CLIMATE_RETRY_POLICY)
def merge_climate_data(
    context: OpExecutionContext,
    noaa: pd.DataFrame,
    ecmwf: pd.DataFrame,
    jma: pd.DataFrame,
    metoffice: pd.DataFrame,
    bom: pd.DataFrame
):
    """Merge the normalized climate datasets into one unified output."""
    filename = "unified_climate_dataset.parquet"
    context.log.info("Merging climate data...")
    
    merged = pd.concat([noaa, ecmwf, jma, metoffice, bom], ignore_index=True)
    merged.to_parquet(filename, index=False)
    context.log.info(f"Saved unified dataset to {filename}")
    return merged

@job
def climate_data_fusion_pipeline():
    """
    Climate Data Fusion Pipeline.
    Fan-out: Download from 5 agencies.
    Fan-in: Normalize each, then merge.
    """
    # Download Stage (Fan-out)
    noaa_raw = download_noaa()
    ecmwf_raw = download_ecmwf()
    jma_raw = download_jma()
    metoffice_raw = download_metoffice()
    bom_raw = download_bom()

    # Normalize Stage
    noaa_norm = normalize_noaa(noaa_raw)
    ecmwf_norm = normalize_ecmwf(ecmwf_raw)
    jma_norm = normalize_jma(jma_raw)
    metoffice_norm = normalize_metoffice(metoffice_raw)
    bom_norm = normalize_bom(bom_raw)

    # Merge Stage (Fan-in)
    merge_climate_data(noaa_norm, ecmwf_norm, jma_norm, metoffice_norm, bom_norm)

if __name__ == '__main__':
    climate_data_fusion_pipeline.execute_in_process()