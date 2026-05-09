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
    
    source_url = "https://ecmwf.int/data/stations.csv"
    destination_path = "ecmwf_data.csv"
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    with open(destination_path, "wb") as f:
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
    import os
    
    source_url = "ftp://noaa.gov/weather/stations.csv"
    destination_path = "noaa_data.csv"
    
    try:
        urllib.request.urlretrieve(source_url, destination_path)
        status = "success"
    except Exception as e:
        status = f"failed: {str(e)}"
    
    output_file = destination_path
    execution_status = status
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    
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

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import pandas as pd
    import os
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    if os.path.exists(input_path):
        df = pd.read_csv(input_path)
        # Placeholder for normalization logic to match shared climate schema
        normalized_df = df.copy()
        normalized_df.to_csv(output_path, index=False)
    else:
        raise FileNotFoundError(f"Input file {input_path} not found.")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import pandas as pd
    import os
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    if os.path.exists(input_path):
        df = pd.read_csv(input_path)
        # Placeholder for normalization logic: mapping JMA columns to shared climate schema
        # Example: df = df.rename(columns={'jma_temp': 'temperature', 'jma_date': 'timestamp'})
        df_normalized = df.copy() 
        df_normalized.to_csv(output_path, index=False)
    else:
        raise FileNotFoundError(f"Input file {input_path} not found.")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import pandas as pd
    
    input_path = 'metoffice_data.csv'
    output_path = 'normalized_metoffice_data.csv'
    
    df = pd.read_csv(input_path)
    
    # Placeholder for normalization logic to match shared climate schema
    # Example: df = df.rename(columns={'old_col': 'new_col'})
    normalized_df = df.copy()
    
    normalized_df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import pandas as pd
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    df = pd.read_csv(input_path)
    # Placeholder for normalization logic to match shared climate schema
    normalized_df = df.copy()
    normalized_df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def merge_climate_data():
    import pandas as pd
    
    noaa_df = pd.read_csv('normalized_noaa_data.csv')
    ecmwf_df = pd.read_csv('normalized_ecmwf_data.csv')
    jma_df = pd.read_csv('normalized_jma_data.csv')
    metoffice_df = pd.read_csv('normalized_metoffice_data.csv')
    bom_df = pd.read_csv('normalized_bom_data.csv')
    
    unified_df = pd.concat([noaa_df, ecmwf_df, jma_df, metoffice_df, bom_df], ignore_index=True)
    
    unified_df.to_parquet('unified_climate_dataset.parquet', index=False)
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