from dagster import op, job, RetryPolicy, Output, TimeInterval

# Retry policy as specified: 3 retries with 5 minute delay
RETRY_POLICY = RetryPolicy(max_retries=3, delay=TimeInterval(minutes=5))

@op(retry_policy=RETRY_POLICY)
def download_noaa() -> str:
    """Download NOAA weather-station CSV data from FTP."""
    # Implementation would use ftplib or similar
    return "noaa_data.csv"

@op(retry_policy=RETRY_POLICY)
def download_ecmwf() -> str:
    """Download ECMWF weather-station CSV data from API."""
    # Implementation would use requests
    return "ecmwf_data.csv"

@op(retry_policy=RETRY_POLICY)
def download_jma() -> str:
    """Download JMA weather-station CSV data from API."""
    return "jma_data.csv"

@op(retry_policy=RETRY_POLICY)
def download_metoffice() -> str:
    """Download MetOffice weather-station CSV data from API."""
    return "metoffice_data.csv"

@op(retry_policy=RETRY_POLICY)
def download_bom() -> str:
    """Download BOM weather-station CSV data from API."""
    return "bom_data.csv"

@op(retry_policy=RETRY_POLICY)
def normalize_noaa(input_file: str) -> str:
    """Normalize NOAA data into the shared target format."""
    return "normalized_noaa_data.csv"

@op(retry_policy=RETRY_POLICY)
def normalize_ecmwf(input_file: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    return "normalized_ecmwf_data.csv"

@op(retry_policy=RETRY_POLICY)
def normalize_jma(input_file: str) -> str:
    """Normalize JMA data into the shared target format."""
    return "normalized_jma_data.csv"

@op(retry_policy=RETRY_POLICY)
def normalize_metoffice(input_file: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    return "normalized_metoffice_data.csv"

@op(retry_policy=RETRY_POLICY)
def normalize_bom(input_file: str) -> str:
    """Normalize BOM data into the shared target format."""
    return "normalized_bom_data.csv"

@op(retry_policy=RETRY_POLICY)
def merge_climate_data(
    noaa: str, 
    ecmwf: str, 
    jma: str, 
    metoffice: str, 
    bom: str
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    # Implementation would use pandas to merge the files
    return "unified_climate_dataset.parquet"

@job
def climate_data_fusion_pipeline():
    """
    Climate Data Fusion Pipeline:
    Downloads weather data from 5 agencies, normalizes them, and merges them.
    """
    # Fan-out: Downloads
    noaa_raw = download_noaa()
    ecmwf_raw = download_ecmwf()
    jma_raw = download_jma()
    metoffice_raw = download_metoffice()
    bom_raw = download_bom()

    # Normalization steps
    noaa_norm = normalize_noaa(noaa_raw)
    ecmwf_norm = normalize_ecmwf(ecmwf_raw)
    jma_norm = normalize_jma(jma_raw)
    metoffice_norm = normalize_metoffice(metoffice_raw)
    bom_norm = normalize_bom(bom_raw)

    # Fan-in: Merge
    merge_climate_data(
        noaa=noaa_norm,
        ecmwf=ecmwf_norm,
        jma=jma_norm,
        metoffice=metoffice_norm,
        bom=bom_norm
    )

if __name__ == "__main__":
    climate_data_fusion_pipeline.execute_in_process()