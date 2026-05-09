from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import urllib.request
    import shutil
    import os
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    temp_path = output_path + ".tmp"
    
    req = urllib.request.Request(url, method='GET')
    with urllib.request.urlopen(req, timeout=30) as response:
        with open(temp_path, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)
    
    os.replace(temp_path, output_path)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import urllib.request
    import shutil
    import os
    
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    temp_path = output_path + ".tmp"
    
    req = urllib.request.Request(url, method='GET')
    with urllib.request.urlopen(req, timeout=30) as response:
        with open(temp_path, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)
    
    os.replace(temp_path, output_path)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import urllib.request
    import shutil
    import os
    
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = "jma_data.csv"
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with urllib.request.urlopen(url) as response, open(output_path, 'wb') as out_file:
        shutil.copyfileobj(response, out_file)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import urllib.request
    import shutil
    import os
    
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    temp_path = output_path + ".tmp"
    
    req = urllib.request.Request(url, method='GET')
    with urllib.request.urlopen(req, timeout=30) as response:
        with open(temp_path, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)
    
    os.replace(temp_path, output_path)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    import shutil
    import os
    
    url = "ftp://noaa.gov/weather/stations.csv"
    output_path = os.path.join(".", "noaa_data.csv")
    
    with urllib.request.urlopen(url) as response, open(output_path, 'wb') as out_file:
        shutil.copyfileobj(response, out_file)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import csv
    import os
    
    input_path = os.path.join(".", "bom_data.csv")
    output_path = os.path.join(".", "normalized_bom_data.csv")
    
    with open(input_path, "r", newline="") as infile:
        reader = csv.DictReader(infile)
        rows = list(reader)
    
    with open(output_path, "w", newline="") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    import os
    
    input_path = os.path.join(".", "ecmwf_data.csv")
    output_path = os.path.join(".", "normalized_ecmwf_data.csv")
    
    df = pd.read_csv(input_path)
    
    column_mapping = {
        "temperature_2m": "temperature",
        "relative_humidity_2m": "humidity",
        "surface_pressure": "pressure",
        "wind_speed_10m": "wind_speed",
        "total_precipitation": "precipitation"
    }
    
    df = df.rename(columns=column_mapping)
    
    required_columns = ["temperature", "humidity", "pressure", "wind_speed", "precipitation"]
    for col in required_columns:
        if col not in df.columns:
            df[col] = None
    
    df = df[required_columns]
    
    df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import csv
    import os
    
    input_path = os.path.join(".", "jma_data.csv")
    output_path = os.path.join(".", "normalized_jma_data.csv")
    
    with open(input_path, "r", newline="", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        if not reader.fieldnames:
            raise ValueError("Input CSV has no headers")
        rows = list(reader)
    
    with open(output_path, "w", newline="", encoding="utf-8") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import pandas as pd
    df = pd.read_csv("metoffice_data.csv")
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    df.to_csv("normalized_metoffice_data.csv", index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import csv
    import os
    
    input_path = os.path.join(".", "noaa_data.csv")
    output_path = os.path.join(".", "normalized_noaa_data.csv")
    
    with open(input_path, 'r', newline='') as infile:
        reader = csv.DictReader(infile)
        if not reader.fieldnames:
            raise ValueError("Input CSV has no headers")
        fieldnames = reader.fieldnames
        rows = list(reader)
    
    with open(output_path, 'w', newline='') as outfile:
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
    import pandas as pd
    import os
    
    input_files = [
        "normalized_noaa_data.csv",
        "normalized_ecmwf_data.csv",
        "normalized_jma_data.csv",
        "normalized_metoffice_data.csv",
        "normalized_bom_data.csv"
    ]
    output_file = "unified_climate_dataset.parquet"
    
    dfs = []
    for f in input_files:
        if os.path.exists(f):
            dfs.append(pd.read_csv(f))
    
    if dfs:
        merged = pd.concat(dfs, ignore_index=True)
        merged.to_parquet(output_file, index=False)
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