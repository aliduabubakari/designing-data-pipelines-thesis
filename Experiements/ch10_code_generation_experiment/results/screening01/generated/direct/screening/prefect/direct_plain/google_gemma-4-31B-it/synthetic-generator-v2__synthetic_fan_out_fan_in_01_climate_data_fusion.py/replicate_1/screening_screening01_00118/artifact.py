import requests
import pandas as pd
from prefect import flow, task
from datetime import timedelta

# Default retry policy as per pipeline description
RETRY_POLICY = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5)
}

@task(**RETRY_POLICY)
def download_noaa():
    print("Downloading NOAA data from ftp://noaa.gov/weather/stations.csv")
    # Simulating http_request/ftp mechanism
    filename = "noaa_data.csv"
    with open(filename, "w") as f:
        f.write("noaa,temp,precip\n1,20.5,0.1")
    return filename

@task(**RETRY_POLICY)
def download_ecmwf():
    print("Downloading ECMWF data from https://ecmwf.int/data/stations.csv")
    filename = "ecmwf_data.csv"
    with open(filename, "w") as f:
        f.write("ecmwf,t,p\n1,20.2,0.2")
    return filename

@task(**RETRY_POLICY)
def download_jma():
    print("Downloading JMA data from https://jma.go.jp/weather/stations.csv")
    filename = "jma_data.csv"
    with open(filename, "w") as f:
        f.write("jma,temp_c,precip_mm\n1,21.0,0.0")
    return filename

@task(**RETRY_POLICY)
def download_metoffice():
    print("Downloading MetOffice data from https://metoffice.gov.uk/data/stations.csv")
    filename = "metoffice_data.csv"
    with open(filename, "w") as f:
        f.write("met,temp,rain\n1,19.8,0.3")
    return filename

@task(**RETRY_POLICY)
def download_bom():
    print("Downloading BOM data from https://bom.gov.au/observations/stations.csv")
    filename = "bom_data.csv"
    with open(filename, "w") as f:
        f.write("bom,t_deg,p_mm\n1,22.1,0.1")
    return filename

@task(**RETRY_POLICY)
def normalize_noaa(input_file):
    print(f"Normalizing {input_file}")
    output_file = "normalized_noaa_data.csv"
    df = pd.read_csv(input_file)
    df.columns = ['source', 'temperature', 'precipitation']
    df.to_csv(output_file, index=False)
    return output_file

@task(**RETRY_POLICY)
def normalize_ecmwf(input_file):
    print(f"Normalizing {input_file}")
    output_file = "normalized_ecmwf_data.csv"
    df = pd.read_csv(input_file)
    df.columns = ['source', 'temperature', 'precipitation']
    df.to_csv(output_file, index=False)
    return output_file

@task(**RETRY_POLICY)
def normalize_jma(input_file):
    print(f"Normalizing {input_file}")
    output_file = "normalized_jma_data.csv"
    df = pd.read_csv(input_file)
    df.columns = ['source', 'temperature', 'precipitation']
    df.to_csv(output_file, index=False)
    return output_file

@task(**RETRY_POLICY)
def normalize_metoffice(input_file):
    print(f"Normalizing {input_file}")
    output_file = "normalized_metoffice_data.csv"
    df = pd.read_csv(input_file)
    df.columns = ['source', 'temperature', 'precipitation']
    df.to_csv(output_file, index=False)
    return output_file

@task(**RETRY_POLICY)
def normalize_bom(input_file):
    print(f"Normalizing {input_file}")
    output_file = "normalized_bom_data.csv"
    df = pd.read_csv(input_file)
    df.columns = ['source', 'temperature', 'precipitation']
    df.to_csv(output_file, index=False)
    return output_file

@task(**RETRY_POLICY)
def merge_climate_data(normalized_files):
    print(f"Merging files: {normalized_files}")
    dfs = [pd.read_csv(f) for f in normalized_files]
    unified_df = pd.concat(dfs, ignore_index=True)
    output_file = "unified_climate_dataset.parquet"
    unified_df.to_parquet(output_file)
    return output_file

@flow(name="climate_data_fusion_pipeline")
def climate_data_fusion_pipeline():
    """
    Climate Data Fusion Pipeline: Fan-out to download and normalize, 
    then fan-in to merge into a unified dataset.
    
    Deployment Note: To schedule this @daily, use a Prefect Deployment 
    with a cron schedule: '0 0 * * *'.
    """
    # Fan-out: Download phase (Parallel)
    f_noaa = download_noaa.submit()
    f_ecmwf = download_ecmwf.submit()
    f_jma = download_jma.submit()
    f_met = download_metoffice.submit()
    f_bom = download_bom.submit()

    # Fan-out: Normalization phase (Parallel, dependent on respective downloads)
    n_noaa = normalize_noaa.submit(f_noaa)
    n_ecmwf = normalize_ecmwf.submit(f_ecmwf)
    n_jma = normalize_jma.submit(f_jma)
    n_met = normalize_metoffice.submit(f_met)
    n_bom = normalize_bom.submit(f_bom)

    # Fan-in: Gather all normalized files and merge
    normalized_files = [n_noaa, n_ecmwf, n_jma, n_met, n_bom]
    # Wait for all normalization tasks to complete before merging
    final_dataset = merge_climate_data(
        [res.result() for res in normalized_files]
    )
    
    return final_dataset

if __name__ == "__main__":
    climate_data_fusion_pipeline()