from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import requests
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, "wb") as f:
        f.write(response.content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import requests
    
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, "wb") as f:
        f.write(response.content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import requests
    
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = "jma_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, "wb") as f:
        f.write(response.content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import requests
    
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, "wb") as f:
        f.write(response.content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    
    source_url = "ftp://noaa.gov/weather/stations.csv"
    destination_path = "noaa_data.csv"
    
    with urllib.request.urlopen(source_url) as response:
        with open(destination_path, 'wb') as output_file:
            output_file.write(response.read())
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import pandas as pd
    
    input_path = 'bom_data.csv'
    output_path = 'normalized_bom_data.csv'
    
    df = pd.read_csv(input_path)
    
    # Define the shared climate schema mapping
    # This is a minimal deterministic transformation based on the task description
    schema_mapping = {
        'source_id': 'station_id',
        'temp_c': 'temperature',
        'precip_mm': 'precipitation',
        'obs_time': 'timestamp'
    }
    
    # Normalize columns based on mapping, keeping only existing columns
    df_normalized = df.rename(columns=schema_mapping)[ [col for col in schema_mapping.values() if col in df.rename(columns=schema_mapping).columns] ]
    
    df_normalized.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    df = pd.read_csv(input_path)
    
    # Minimal normalization: standardize column names to lowercase and strip whitespace
    df.columns = [col.strip().lower() for col in df.columns]
    
    # Ensure deterministic output by sorting by index if not already
    df = df.sort_index()
    
    df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import pandas as pd
    
    input_path = 'jma_data.csv'
    output_path = 'normalized_jma_data.csv'
    
    df = pd.read_csv(input_path)
    
    # Define shared climate schema mapping
    # This is a minimal deterministic transformation based on the task description
    schema_mapping = {
        'source': 'JMA',
        'normalized_at': pd.Timestamp.now(tz='UTC').isoformat()
    }
    
    # Apply normalization logic (minimal implementation)
    normalized_df = df.copy()
    for key, value in schema_mapping.items():
        normalized_df[key] = value
    
    normalized_df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import pandas as pd
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    df = pd.read_csv(input_path)
    
    # Define shared climate schema mapping
    # This is a minimal deterministic transformation based on the task description
    schema_mapping = {
        "timestamp": "observation_time",
        "temp": "temperature",
        "precip": "precipitation",
        "station_id": "station_id"
    }
    
    df_normalized = df.rename(columns=schema_mapping)
    df_normalized = df_normalized[[col for col in schema_mapping.values() if col in df_normalized.columns]]
    
    df_normalized.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import pandas as pd
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    df = pd.read_csv(input_path)
    
    # Minimal normalization logic to align with a shared climate schema
    # Assuming standard NOAA columns: 'date', 'station', 'value'
    # Mapping to shared schema: 'timestamp', 'station_id', 'measurement'
    column_mapping = {
        'date': 'timestamp',
        'station': 'station_id',
        'value': 'measurement'
    }
    
    df_normalized = df.rename(columns=column_mapping)
    
    # Ensure only schema-compliant columns are kept
    final_columns = list(column_mapping.values())
    df_normalized = df_normalized[[col for col in final_columns if col in df_normalized.columns]]
    
    df_normalized.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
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