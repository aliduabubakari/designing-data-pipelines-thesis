from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import requests
    import csv
    import os
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        f.write(response.text)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import requests
    import csv
    import os
    
    source_url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        f.write(response.text)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import requests
    import csv
    import os
    
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = "jma_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        f.write(response.text)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import requests
    import csv
    import os
    
    source_url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        f.write(response.text)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import ftplib
    import os
    import tempfile
    import csv
    
    ftp_url = "ftp://noaa.gov/weather/stations.csv"
    output_path = "noaa_data.csv"
    
    parsed_url = ftplib.parse220(ftp_url)
    host = parsed_url.hostname
    path = parsed_url.path
    
    with ftplib.FTP(host) as ftp:
        ftp.login()
        with tempfile.NamedTemporaryFile(mode='w+', delete=False, newline='') as tmp:
            ftp.retrlines(f'RETR {path}', tmp.write)
            tmp.seek(0)
            reader = csv.reader(tmp)
            with open(output_path, 'w', newline='') as out:
                writer = csv.writer(out)
                writer.writerows(reader)
        os.unlink(tmp.name)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    import json
    import os
    
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_csv(input_path)
    required_columns = ["station_id", "date", "temperature", "precipitation"]
    for col in required_columns:
        if col not in df.columns:
            raise ValueError(f"Missing required column: {col}")
    
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df = df.dropna(subset=["date"])
    df["date"] = df["date"].dt.strftime("%Y-%m-%d")
    df["temperature"] = pd.to_numeric(df["temperature"], errors="coerce")
    df["precipitation"] = pd.to_numeric(df["precipitation"], errors="coerce")
    df = df.dropna(subset=["temperature", "precipitation"])
    df = df[["station_id", "date", "temperature", "precipitation"]]
    df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import pandas as pd
    import numpy as np
    import os
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    df = pd.read_csv(input_path)
    required_columns = ["time", "latitude", "longitude", "variable", "value"]
    if not all(col in df.columns for col in required_columns):
        raise ValueError("Input CSV missing required columns")
    df["time"] = pd.to_datetime(df["time"], errors="coerce")
    df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")
    df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["time", "latitude", "longitude", "value"])
    df["variable"] = df["variable"].astype(str).str.strip()
    df = df[["time", "latitude", "longitude", "variable", "value"]]
    df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import pandas as pd
    import os
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_csv(input_path)
    required_columns = ["station_id", "date", "temperature", "precipitation"]
    if not all(col in df.columns for col in required_columns):
        raise ValueError(f"Input CSV must contain columns: {required_columns}")
    
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df = df.dropna(subset=["date"])
    df["temperature"] = pd.to_numeric(df["temperature"], errors="coerce")
    df["precipitation"] = pd.to_numeric(df["precipitation"], errors="coerce")
    df = df[["station_id", "date", "temperature", "precipitation"]]
    df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import pandas as pd
    import logging
    
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger(__name__)
    
    def normalize_metoffice_data(input_path, output_path):
        try:
            df = pd.read_csv(input_path)
            required_columns = {'station_id', 'date', 'temperature', 'precipitation', 'humidity'}
            if not required_columns.issubset(df.columns):
                missing = required_columns - set(df.columns)
                raise ValueError(f"Missing required columns: {missing}")
            df['date'] = pd.to_datetime(df['date'], errors='coerce')
            df = df.dropna(subset=['date'])
            df['temperature'] = pd.to_numeric(df['temperature'], errors='coerce')
            df['precipitation'] = pd.to_numeric(df['precipitation'], errors='coerce')
            df['humidity'] = pd.to_numeric(df['humidity'], errors='coerce')
            df = df.sort_values(['station_id', 'date'])
            df.to_csv(output_path, index=False)
            logger.info(f"Normalized data saved to {output_path}")
            return output_path
        except Exception as e:
            logger.error(f"Normalization failed: {e}")
            raise
    
    input_file = "metoffice_data.csv"
    output_file = "normalized_metoffice_data.csv"
    normalize_metoffice_data(input_file, output_file)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import pandas as pd
    import json
    import os
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_csv(input_path)
    required_columns = ["station_id", "date", "temperature", "precipitation", "humidity"]
    missing_columns = [col for col in required_columns if col not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing required columns: {missing_columns}")
    
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df = df.dropna(subset=["date"])
    df["temperature"] = pd.to_numeric(df["temperature"], errors="coerce")
    df["precipitation"] = pd.to_numeric(df["precipitation"], errors="coerce")
    df["humidity"] = pd.to_numeric(df["humidity"], errors="coerce")
    df = df.dropna(subset=["temperature", "precipitation", "humidity"])
    df["date"] = df["date"].dt.strftime("%Y-%m-%d")
    df = df[required_columns]
    df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def merge_climate_data():
    import pandas as pd
    import os
    
    input_files = [
        "normalized_noaa_data.csv",
        "normalized_ecmwf_data.csv",
        "normalized_jma_data.csv",
        "normalized_metoffice_data.csv",
        "normalized_bom_data.csv"
    ]
    
    dataframes = []
    for file in input_files:
        if os.path.exists(file):
            df = pd.read_csv(file)
            dataframes.append(df)
        else:
            raise FileNotFoundError(f"Input file {file} not found.")
    
    if dataframes:
        merged_df = pd.concat(dataframes, ignore_index=True)
        merged_df.to_parquet("unified_climate_dataset.parquet", index=False)
    else:
        raise ValueError("No dataframes to merge.")
    return python_task

@flow
def climate_data_fusion_pipeline():
    download_bom_future = download_bom.submit()
    download_ecmwf_future = download_ecmwf.submit()
    download_jma_future = download_jma.submit()
    download_metoffice_future = download_metoffice.submit()
    download_noaa_future = download_noaa.submit()
    normalize_bom_future = normalize_bom.submit(wait_for=[download_bom_future])
    normalize_ecmwf_future = normalize_ecmwf.submit(wait_for=[download_ecmwf_future])
    normalize_jma_future = normalize_jma.submit(wait_for=[download_jma_future])
    normalize_metoffice_future = normalize_metoffice.submit(wait_for=[download_metoffice_future])
    normalize_noaa_future = normalize_noaa.submit(wait_for=[download_noaa_future])
    merge_climate_data_future = merge_climate_data.submit(wait_for=[normalize_bom_future, normalize_ecmwf_future, normalize_jma_future, normalize_metoffice_future, normalize_noaa_future])

if __name__ == '__main__':
    climate_data_fusion_pipeline()