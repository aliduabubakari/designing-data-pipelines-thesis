from datetime import timedelta
from prefect import flow, task

# Retry configuration as per requirements
RETRY_CONFIG = {"retries": 3, "retry_delay": timedelta(minutes=5)}

@task(**RETRY_CONFIG)
def download_noaa() -> str:
    """Download NOAA weather-station CSV data from FTP."""
    # Simulation of downloading from ftp://noaa.gov/weather/stations.csv
    filename = "noaa_data.csv"
    print(f"Downloading NOAA data to {filename}")
    return filename

@task(**RETRY_CONFIG)
def download_ecmwf() -> str:
    """Download ECMWF weather-station CSV data from API."""
    # Simulation of downloading from https://ecmwf.int/data/stations.csv
    filename = "ecmwf_data.csv"
    print(f"Downloading ECMWF data to {filename}")
    return filename

@task(**RETRY_CONFIG)
def download_jma() -> str:
    """Download JMA weather-station CSV data from API."""
    # Simulation of downloading from https://jma.go.jp/weather/stations.csv
    filename = "jma_data.csv"
    print(f"Downloading JMA data to {filename}")
    return filename

@task(**RETRY_CONFIG)
def download_metoffice() -> str:
    """Download MetOffice weather-station CSV data from API."""
    # Simulation of downloading from https://metoffice.gov.uk/data/stations.csv
    filename = "metoffice_data.csv"
    print(f"Downloading MetOffice data to {filename}")
    return filename

@task(**RETRY_CONFIG)
def download_bom() -> str:
    """Download BOM weather-station CSV data from API."""
    # Simulation of downloading from https://bom.gov.au/observations/stations.csv
    filename = "bom_data.csv"
    print(f"Downloading BOM data to {filename}")
    return filename

@task(**RETRY_CONFIG)
def normalize_noaa(input_file: str) -> str:
    """Normalize NOAA data into the shared target format."""
    output_file = "normalized_noaa_data.csv"
    print(f"Normalizing {input_file} -> {output_file}")
    return output_file

@task(**RETRY_CONFIG)
def normalize_ecmwf(input_file: str) -> str:
    """Normalize ECMWF data into the shared target format."""
    output_file = "normalized_ecmwf_data.csv"
    print(f"Normalizing {input_file} -> {output_file}")
    return output_file

@task(**RETRY_CONFIG)
def normalize_jma(input_file: str) -> str:
    """Normalize JMA data into the shared target format."""
    output_file = "normalized_jma_data.csv"
    print(f"Normalizing {input_file} -> {output_file}")
    return output_file

@task(**RETRY_CONFIG)
def normalize_metoffice(input_file: str) -> str:
    """Normalize MetOffice data into the shared target format."""
    output_file = "normalized_metoffice_data.csv"
    print(f"Normalizing {input_file} -> {output_file}")
    return output_file

@task(**RETRY_CONFIG)
def normalize_bom(input_file: str) -> str:
    """Normalize BOM data into the shared target format."""
    output_file = "normalized_bom_data.csv"
    print(f"Normalizing {input_file} -> {output_file}")
    return output_file

@task(**RETRY_CONFIG)
def merge_climate_data(
    noaa_file: str,
    ecmwf_file: str,
    jma_file: str,
    metoffice_file: str,
    bom_file: str
) -> str:
    """Merge the normalized climate datasets into one unified output."""
    output_file = "unified_climate_dataset.parquet"
    print(f"Merging {noaa_file}, {ecmwf_file}, {jma_file}, {metoffice_file}, {bom_file}")
    print(f"Creating unified dataset: {output_file}")
    return output_file

@flow(name="climate_data_fusion_pipeline")
def climate_data_fusion_pipeline():
    """
    Climate Data Fusion Pipeline
    Topology: Fan-out (downloads) -> Parallel Normalization -> Fan-in (merge)
    """
    
    # --- FAN OUT: Downloads ---
    # Using .submit() for parallel execution of downloads
    noaa_raw = download_noaa.submit()
    ecmwf_raw = download_ecmwf.submit()
    jma_raw = download_jma.submit()
    metoffice_raw = download_metoffice.submit()
    bom_raw = download_bom.submit()

    # --- PARALLEL PROCESSING: Normalization ---
    # Each normalization task depends on its specific download task
    norm_noaa = normalize_noaa.submit(noaa_raw)
    norm_ecmwf = normalize_ecmwf.submit(ecmwf_raw)
    norm_jma = normalize_jma.submit(jma_raw)
    norm_metoffice = normalize_metoffice.submit(metoffice_raw)
    norm_bom = normalize_bom.submit(bom_raw)

    # --- FAN IN: Merge ---
    # The merge task waits for all normalization tasks to complete
    # We use .result() to gather the outputs for the final task
    unified_dataset = merge_climate_data(
        noaa_file=norm_noaa.result(),
        ecmwf_file=norm_ecmwf.result(),
        jma_file=norm_jma.result(),
        metoffice_file=norm_metoffice.result(),
        bom_file=norm_bom.result()
    )

    return unified_dataset

if __name__ == "__main__":
    # Deployment Note: 
    # To schedule this pipeline daily via cron, use:
    # prefect deployment build ./this_file.py:climate_data_fusion_pipeline -n climate-deployment --cron "@daily"
    climate_data_fusion_pipeline()