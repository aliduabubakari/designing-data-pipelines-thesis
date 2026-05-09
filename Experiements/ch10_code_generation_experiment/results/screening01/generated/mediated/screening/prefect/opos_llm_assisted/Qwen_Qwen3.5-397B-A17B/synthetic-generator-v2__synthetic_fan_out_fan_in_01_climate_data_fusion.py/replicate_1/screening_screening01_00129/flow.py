from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import urllib.request
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    with urllib.request.urlopen(url, timeout=60) as response:
        data = response.read()
    
    with open(output_path, "wb") as f:
        f.write(data)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import urllib.request
    import os
    
    source_url = "https://ecmwf.int/data/stations.csv"
    destination_path = "ecmwf_data.csv"
    
    dest_dir = os.path.dirname(destination_path)
    if dest_dir:
        os.makedirs(dest_dir, exist_ok=True)
    
    urllib.request.urlretrieve(source_url, destination_path)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import urllib.request
    
    source_url = "https://jma.go.jp/weather/stations.csv"
    target_path = "jma_data.csv"
    
    try:
        with urllib.request.urlopen(source_url, timeout=60) as resp:
            data = resp.read()
        with open(target_path, "wb") as f:
            f.write(data)
    except Exception as e:
        raise RuntimeError(f"Failed to extract JMA data: {str(e)}")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import urllib.request
    import shutil
    
    source_url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    
    with urllib.request.urlopen(source_url) as response, open(output_path, "wb") as out_file:
        if response.status != 200:
            raise RuntimeError(f"HTTP Error: {response.status}")
        shutil.copyfileobj(response, out_file)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import urllib.request
    import os
    
    source_url = "ftp://noaa.gov/weather/stations.csv"
    destination_path = "noaa_data.csv"
    
    urllib.request.urlretrieve(source_url, destination_path)
    
    if not os.path.isfile(destination_path):
        raise FileNotFoundError(f"Download verification failed: {destination_path} not found")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    import os
    
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    
    output_dir = os.path.dirname(output_path)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    
    df = pd.read_csv(input_path, dtype=str, keep_default_na=False)
    df.columns = [str(c).strip().lower().replace(" ", "_").replace("-", "_") for c in df.columns]
    df.to_csv(output_path, index=False, encoding="utf-8")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import pandas as pd
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    df = pd.read_csv(input_path)
    df = df.rename(columns=lambda c: str(c).strip().lower())
    df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import csv
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    with open(input_path, "r", encoding="utf-8") as infile, open(output_path, "w", encoding="utf-8", newline="") as outfile:
        reader = csv.DictReader(infile)
        new_fieldnames = [str(f).strip().lower().replace(" ", "_") for f in reader.fieldnames]
        field_map = {old: new for old, new in zip(reader.fieldnames, new_fieldnames)}
        writer = csv.DictWriter(outfile, fieldnames=new_fieldnames)
        writer.writeheader()
        for row in reader:
            normalized_row = {field_map[k]: v.strip() if isinstance(v, str) else v for k, v in row.items()}
            writer.writerow(normalized_row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import csv
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    column_mapping = {
        "obs_time": "timestamp",
        "observation_time": "timestamp",
        "temp": "temperature",
        "temperature": "temperature",
        "rain": "precipitation",
        "rainfall": "precipitation",
        "latitude": "latitude",
        "lat": "latitude",
        "longitude": "longitude",
        "lon": "longitude"
    }
    with open(input_path, "r", newline="", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        if reader.fieldnames:
            output_fieldnames = []
            seen = set()
            for col in reader.fieldnames:
                normalized = column_mapping.get(col, col)
                if normalized not in seen:
                    output_fieldnames.append(normalized)
                    seen.add(normalized)
            with open(output_path, "w", newline="", encoding="utf-8") as outfile:
                writer = csv.DictWriter(outfile, fieldnames=output_fieldnames)
                writer.writeheader()
                for row in reader:
                    normalized_row = {column_mapping.get(k, k): v for k, v in row.items()}
                    writer.writerow(normalized_row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import pandas as pd
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    df = pd.read_csv(input_path, encoding="utf-8")
    df.columns = [str(col).lower().strip() for col in df.columns]
    for col in df.columns:
        if "date" in col or "time" in col:
            df[col] = pd.to_datetime(df[col], errors="coerce")
    df.to_csv(output_path, index=False, encoding="utf-8")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def merge_climate_data():
    import pandas as pd
    input_paths = [normalized_noaa_file, normalized_ecmwf_file, normalized_jma_file, normalized_metoffice_file, normalized_bom_file]
    dfs = [pd.read_csv(p) for p in input_paths if p]
    merged = pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()
    merged.to_parquet(unified_climate_dataset, index=False)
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