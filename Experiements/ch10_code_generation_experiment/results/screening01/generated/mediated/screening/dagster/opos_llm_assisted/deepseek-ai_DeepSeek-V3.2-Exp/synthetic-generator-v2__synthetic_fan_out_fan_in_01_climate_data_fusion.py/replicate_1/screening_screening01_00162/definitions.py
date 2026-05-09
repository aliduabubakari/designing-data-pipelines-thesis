from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import requests
    import csv
    import os
    
    source_url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        f.write(response.text)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import requests
    import csv
    from pathlib import Path
    
    source_url = "https://ecmwf.int/data/stations.csv"
    output_path = Path("ecmwf_data.csv")
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    content = response.content.decode('utf-8')
    reader = csv.reader(content.splitlines())
    data = list(reader)
    
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerows(data)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import requests
    import csv
    import os
    
    url = "https://jma.go.jp/weather/stations.csv"
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    data = response.text
    output_path = "jma_data.csv"
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        f.write(data)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import requests
    import csv
    import os
    
    source_url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    content = response.content.decode('utf-8')
    reader = csv.reader(content.splitlines())
    data = list(reader)
    
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerows(data)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import ftplib
    import os
    import tempfile
    
    ftp_url = "ftp://noaa.gov/weather/stations.csv"
    output_path = "noaa_data.csv"
    
    parsed_url = ftplib.parse220(ftp_url)
    host = parsed_url[0]
    path = parsed_url[1]
    
    with tempfile.NamedTemporaryFile(mode='wb', delete=False) as tmp_file:
        with ftplib.FTP(host) as ftp:
            ftp.login()
            ftp.retrbinary(f"RETR {path}", tmp_file.write)
        tmp_path = tmp_file.name
    
    os.replace(tmp_path, output_path)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import pandas as pd
    import json
    import os
    
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file {input_path} not found")
    
    df = pd.read_csv(input_path)
    
    required_columns = ['station_id', 'date', 'temperature', 'precipitation']
    for col in required_columns:
        if col not in df.columns:
            raise ValueError(f"Missing required column: {col}")
    
    df['date'] = pd.to_datetime(df['date'], errors='coerce')
    df = df.dropna(subset=['date'])
    df['date'] = df['date'].dt.strftime('%Y-%m-%d')
    
    df['temperature'] = pd.to_numeric(df['temperature'], errors='coerce')
    df['precipitation'] = pd.to_numeric(df['precipitation'], errors='coerce')
    
    df = df[['station_id', 'date', 'temperature', 'precipitation']]
    df = df.dropna()
    
    df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    import os
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_csv(input_path)
    required_columns = ["time", "latitude", "longitude", "variable", "value"]
    for col in required_columns:
        if col not in df.columns:
            raise ValueError(f"Missing required column: {col}")
    
    df["time"] = pd.to_datetime(df["time"], errors="coerce")
    if df["time"].isnull().any():
        raise ValueError("Invalid time values encountered")
    
    df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")
    df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
    if df["latitude"].isnull().any() or df["longitude"].isnull().any():
        raise ValueError("Invalid latitude or longitude values")
    
    df["variable"] = df["variable"].astype(str)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    if df["value"].isnull().any():
        raise ValueError("Invalid value entries")
    
    normalized_df = df[required_columns].copy()
    normalized_df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import pandas as pd
    import os
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    df = pd.read_csv(input_path)
    df_normalized = df.rename(columns=str.lower).dropna(how='all')
    df_normalized.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import pandas as pd
    import os
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    df = pd.read_csv(input_path)
    df_normalized = df.rename(columns=str.lower).rename(columns=lambda x: x.replace(' ', '_'))
    df_normalized.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import pandas as pd
    import os
    
    input_path = "noaa_raw_file"
    output_path = "normalized_noaa_file"
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    
    df = pd.read_csv(input_path)
    required_columns = {"station_id", "date", "temperature", "precipitation"}
    if not required_columns.issubset(df.columns):
        raise ValueError(f"Missing required columns. Expected: {required_columns}")
    
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df = df.dropna(subset=["date"])
    df["temperature"] = pd.to_numeric(df["temperature"], errors="coerce")
    df["precipitation"] = pd.to_numeric(df["precipitation"], errors="coerce")
    df = df.fillna({"temperature": 0.0, "precipitation": 0.0})
    df = df.sort_values(["station_id", "date"])
    df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
    import pandas as pd
    import os
    
    input_files = {
        'noaa': 'normalized_noaa_data.csv',
        'ecmwf': 'normalized_ecmwf_data.csv',
        'jma': 'normalized_jma_data.csv',
        'metoffice': 'normalized_metoffice_data.csv',
        'bom': 'normalized_bom_data.csv'
    }
    
    dataframes = []
    for key, filename in input_files.items():
        if os.path.exists(filename):
            df = pd.read_csv(filename)
            df['source'] = key
            dataframes.append(df)
        else:
            raise FileNotFoundError(f"Input file {filename} not found.")
    
    if not dataframes:
        raise ValueError("No input data found to merge.")
    
    merged_df = pd.concat(dataframes, ignore_index=True)
    merged_df.to_parquet('unified_climate_dataset.parquet', index=False)
    return python_task

@job
def climate_data_fusion_pipeline():
    download_bom_result = download_bom()
    download_ecmwf_result = download_ecmwf()
    download_jma_result = download_jma()
    download_metoffice_result = download_metoffice()
    download_noaa_result = download_noaa()
    normalize_bom_result = normalize_bom(download_bom_result)
    normalize_ecmwf_result = normalize_ecmwf(download_ecmwf_result)
    normalize_jma_result = normalize_jma(download_jma_result)
    normalize_metoffice_result = normalize_metoffice(download_metoffice_result)
    normalize_noaa_result = normalize_noaa(download_noaa_result)
    merge_climate_data_result = merge_climate_data(normalize_bom_result, normalize_ecmwf_result, normalize_jma_result, normalize_metoffice_result, normalize_noaa_result)