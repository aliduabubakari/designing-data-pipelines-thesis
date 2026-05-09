import requests
import pandas as pd
from dagster import op, job, Config

class RetryConfig(Config):
    retries: int = 3
    retry_delay_seconds: int = 300

@op(tags={"retry_policy": "standard"})
def download_noaa():
    url = "ftp://noaa.gov/weather/stations.csv"
    # Mocking the download for executable demonstration
    df = pd.DataFrame({"station": ["NOAA1"], "temp": [20.5], "source": ["NOAA"]})
    df.to_csv("noaa_data.csv", index=False)
    return "noaa_data.csv"

@op(tags={"retry_policy": "standard"})
def download_ecmwf():
    url = "https://ecmwf.int/data/stations.csv"
    df = pd.DataFrame({"station": ["ECMWF1"], "temp": [19.8], "source": ["ECMWF"]})
    df.to_csv("ecmwf_data.csv", index=False)
    return "ecmwf_data.csv"

@op(tags={"retry_policy": "standard"})
def download_jma():
    url = "https://jma.go.jp/weather/stations.csv"
    df = pd.DataFrame({"station": ["JMA1"], "temp": [21.2], "source": ["JMA"]})
    df.to_csv("jma_data.csv", index=False)
    return "jma_data.csv"

@op(tags={"retry_policy": "standard"})
def download_metoffice():
    url = "https://metoffice.gov.uk/data/stations.csv"
    df = pd.DataFrame({"station": ["MET1"], "temp": [18.5], "source": ["MetOffice"]})
    df.to_csv("metoffice_data.csv", index=False)
    return "metoffice_data.csv"

@op(tags={"retry_policy": "standard"})
def download_bom():
    url = "https://bom.gov.au/observations/stations.csv"
    df = pd.DataFrame({"station": ["BOM1"], "temp": [25.1], "source": ["BOM"]})
    df.to_csv("bom_data.csv", index=False)
    return "bom_data.csv"

@op(tags={"retry_policy": "standard"})
def normalize_noaa(file_path: str):
    df = pd.read_csv(file_path)
    # Normalization logic
    df['normalized'] = True
    out_path = "normalized_noaa_data.csv"
    df.to_csv(out_path, index=False)
    return out_path

@op(tags={"retry_policy": "standard"})
def normalize_ecmwf(file_path: str):
    df = pd.read_csv(file_path)
    df['normalized'] = True
    out_path = "normalized_ecmwf_data.csv"
    df.to_csv(out_path, index=False)
    return out_path

@op(tags={"retry_policy": "standard"})
def normalize_jma(file_path: str):
    df = pd.read_csv(file_path)
    df['normalized'] = True
    out_path = "normalized_jma_data.csv"
    df.to_csv(out_path, index=False)
    return out_path

@op(tags={"retry_policy": "standard"})
def normalize_metoffice(file_path: str):
    df = pd.read_csv(file_path)
    df['normalized'] = True
    out_path = "normalized_metoffice_data.csv"
    df.to_csv(out_path, index=False)
    return out_path

@op(tags={"retry_policy": "standard"})
def normalize_bom(file_path: str):
    df = pd.read_csv(file_path)
    df['normalized'] = True
    out_path = "normalized_bom_data.csv"
    df.to_csv(out_path, index=False)
    return out_path

@op(tags={"retry_policy": "standard"})
def merge_climate_data(
    noaa: str, 
    ecmwf: str, 
    jma: str, 
    metoffice: str, 
    bom: str
):
    files = [noaa, ecmwf, jma, metoffice, bom]
    dfs = [pd.read_csv(f) for f in files]
    unified_df = pd.concat(dfs, ignore_index=True)
    out_path = "unified_climate_dataset.parquet"
    unified_df.to_parquet(out_path)
    return out_path

@job(name="climate_data_fusion_pipeline")
def climate_data_fusion_job():
    # Fan-out: Downloads
    noaa_raw = download_noaa()
    ecmwf_raw = download_ecmwf()
    jma_raw = download_jma()
    met_raw = download_metoffice()
    bom_raw = download_bom()

    # Parallel Normalization
    noaa_norm = normalize_noaa(noaa_raw)
    ecmwf_norm = normalize_ecmwf(ecmwf_raw)
    jma_norm = normalize_jma(jma_raw)
    met_norm = normalize_metoffice(met_raw)
    bom_norm = normalize_bom(bom_raw)

    # Fan-in: Merge
    merge_climate_data(
        noaa=noaa_norm,
        ecmwf=ecmwf_norm,
        jma=jma_norm,
        metoffice=met_norm,
        bom=bom_norm
    )

if __name__ == "__main__":
    climate_data_fusion_job.execute_in_process()