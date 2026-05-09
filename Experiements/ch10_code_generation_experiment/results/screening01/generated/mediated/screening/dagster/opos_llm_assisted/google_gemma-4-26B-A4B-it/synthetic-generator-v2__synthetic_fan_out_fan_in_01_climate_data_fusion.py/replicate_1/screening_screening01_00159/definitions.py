from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import requests
    
    source_url = "https://bom.gov.au/observations/stations.csv"
    destination_path = "bom_data.csv"
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    with open(destination_path, 'wb') as f:
        f.write(response.content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import requests
    
    source_url = "https://ecmwf.int/data/stations.csv"
    destination_path = "ecmwf_data.csv"
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    with open(destination_path, "wb") as f:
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
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open("metoffice_data.csv", "wb") as f:
        f.write(response.content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    import os
    
    source_url = "ftp://noaa.gov/weather/stations.csv"
    destination_path = "noaa_data.csv"
    
    try:
        urllib.request.urlretrieve(source_url, destination_path)
        status = "success"
    except Exception as e:
        status = f"failed: {str(e)}"
    
    print(f"Download status: {status}")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import pandas as pd
    
    input_path = 'bom_data.csv'
    output_path = 'normalized_bom_data.csv'
    
    df = pd.read_csv(input_path)
    
    # Define the shared climate schema mapping
    # This is a placeholder for the actual normalization logic
    schema_mapping = {
        'raw_part_number': 'part_id',
        'raw_description': 'description',
        'raw_quantity': 'quantity',
        'raw_unit': 'uom'
    }
    
    # Normalize columns by renaming and ensuring standard types
    df_normalized = df.rename(columns=schema_mapping)
    df_normalized = df_normalized[[col for col in schema_mapping.values() if col in df_normalized.columns]]
    
    df_normalized.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    
    input_path = 'ecmwf_data.csv'
    output_path = 'normalized_ecmwf_data.csv'
    
    df = pd.read_csv(input_path)
    
    # Placeholder for normalization logic to match shared climate schema
    # Example: df = df.rename(columns={'old_col': 'new_col'})
    normalized_df = df.copy()
    
    normalized_df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import pandas as pd
    import os
    
    input_path = 'jma_data.csv'
    output_path = 'normalized_jma_data.csv'
    
    if os.path.exists(input_path):
        df = pd.read_csv(input_path)
        # Placeholder for normalization logic: mapping JMA columns to shared climate schema
        # Example: df = df.rename(columns={'jma_temp': 'temperature', 'jma_date': 'timestamp'})
        df_normalized = df.copy() 
        df_normalized.to_csv(output_path, index=False)
    else:
        raise FileNotFoundError(f"Input file {input_path} not found.")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import pandas as pd
    
    input_path = 'metoffice_data.csv'
    output_path = 'normalized_metoffice_data.csv'
    
    df = pd.read_csv(input_path)
    
    # Define normalization logic here
    # Example: df = df.rename(columns={'old_col': 'new_col'})
    # Example: df['date'] = pd.to_datetime(df['date'])
    
    df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import pandas as pd
    
    input_path = 'noaa_data.csv'
    output_path = 'normalized_noaa_data.csv'
    
    df = pd.read_csv(input_path)
    
    # Define the shared climate schema mapping
    # This is a placeholder for the actual normalization logic
    schema_mapping = {
        'raw_temp': 'temperature',
        'raw_date': 'timestamp',
        'raw_station': 'station_id'
    }
    
    normalized_df = df.rename(columns=schema_mapping)
    
    # Ensure required columns exist or handle missing data
    # For a minimal deterministic task, we assume the mapping is applied
    normalized_df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
    import pandas as pd
    
    noaa_df = pd.read_csv('normalized_noaa_data.csv')
    ecmwf_df = pd.read_csv('normalized_ecmwf_data.csv')
    jma_df = pd.read_csv('normalized_jma_data.csv')
    metoffice_df = pd.read_csv('normalized_metoffice_data.csv')
    bom_df = pd.read_csv('normalized_bom_data.csv')
    
    unified_df = pd.concat([noaa_df, ecmwf_df, jma_df, metoffice_df, bom_df], ignore_index=True)
    
    unified_df.to_parquet('unified_climate_dataset.parquet', index=False)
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