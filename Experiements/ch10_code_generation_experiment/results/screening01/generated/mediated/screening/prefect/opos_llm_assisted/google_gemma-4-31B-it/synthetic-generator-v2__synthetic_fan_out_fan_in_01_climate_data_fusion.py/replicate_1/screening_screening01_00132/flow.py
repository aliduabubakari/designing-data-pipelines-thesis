from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import requests
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, "wb") as f:
        f.write(response.content)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import requests
    
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, "wb") as f:
        f.write(response.content)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import requests
    
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = "jma_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, "wb") as f:
        f.write(response.content)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import requests
    
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, "wb") as f:
        f.write(response.content)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import urllib.request
    
    source_url = "ftp://noaa.gov/weather/stations.csv"
    destination_path = "noaa_data.csv"
    
    with urllib.request.urlopen(source_url) as response:
        with open(destination_path, 'wb') as output_file:
            output_file.write(response.read())
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    
    df = pd.read_csv(input_path)
    
    # Define the shared climate schema mapping
    # This is a minimal deterministic transformation based on the task description
    schema_mapping = {
        'source_timestamp': 'timestamp',
        'station_id': 'station_id',
        'temp_c': 'temperature',
        'precip_mm': 'precipitation'
    }
    
    # Normalize columns: rename existing and fill missing with NaN to ensure schema consistency
    df_normalized = df.rename(columns=schema_mapping)
    for col in schema_mapping.values():
        if col not in df_normalized.columns:
            df_normalized[col] = None
    
    # Select only the columns defined in the shared schema
    df_final = df_normalized[list(schema_mapping.values())]
    
    df_final.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import pandas as pd
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    df = pd.read_csv(input_path)
    
    # Minimal normalization: standardizing column names to lowercase and stripping whitespace
    df.columns = [col.strip().lower() for col in df.columns]
    
    # Ensure deterministic output by sorting by index if not already
    df = df.sort_index()
    
    df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import pandas as pd
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    df = pd.read_csv(input_path)
    
    # Define shared climate schema mapping
    # This is a minimal deterministic transformation based on the task description
    schema_mapping = {
        "source": "JMA",
        "normalized_at": pd.Timestamp.now(tz='UTC').isoformat()
    }
    
    # Apply normalization logic (minimal implementation)
    normalized_df = df.copy()
    for key, value in schema_mapping.items():
        normalized_df[key] = value
    
    normalized_df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import pandas as pd
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    df = pd.read_csv(input_path)
    
    # Define shared climate schema mapping
    # Assuming standard normalization: renaming columns and ensuring types
    schema_mapping = {
        "timestamp": "observation_time",
        "temp_c": "temperature",
        "precip_mm": "precipitation",
        "wind_speed": "wind_speed"
    }
    
    df_normalized = df.rename(columns=schema_mapping)[list(schema_mapping.values())]
    df_normalized.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import pandas as pd
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    df = pd.read_csv(input_path)
    
    # Minimal normalization logic to align with a shared climate schema
    # Assuming standard NOAA columns: 'date', 'station', 'value'
    # Mapping to shared schema: 'timestamp', 'location_id', 'measurement'
    column_mapping = {
        'date': 'timestamp',
        'station': 'location_id',
        'value': 'measurement'
    }
    
    df_normalized = df.rename(columns=column_mapping)[list(column_mapping.values())]
    
    df_normalized.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def merge_climate_data():
    import pandas as pd
    
    input_files = [
        "normalized_noaa_data.csv",
        "normalized_ecmwf_data.csv",
        "normalized_jma_data.csv",
        "normalized_metoffice_data.csv",
        "normalized_bom_data.csv"
    ]
    
    dataframes = [pd.read_csv(file) for file in input_files]
    unified_df = pd.concat(dataframes, ignore_index=True)
    unified_df.to_parquet("unified_climate_dataset.parquet", index=False)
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