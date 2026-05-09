from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import urllib.request
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    with urllib.request.urlopen(url, timeout=30) as response:
        data = response.read()
        with open(output_path, 'wb') as f:
            f.write(data)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import urllib.request
    
    source_url = "https://ecmwf.int/data/stations.csv"
    destination_path = "ecmwf_data.csv"
    
    urllib.request.urlretrieve(source_url, destination_path)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import urllib.request
    
    source_url = "https://jma.go.jp/weather/stations.csv"
    output_file = "jma_data.csv"
    
    urllib.request.urlretrieve(source_url, output_file)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import urllib.request
    
    source_url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    
    urllib.request.urlretrieve(source_url, output_path)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import urllib.request
    
    source_url = "ftp://noaa.gov/weather/stations.csv"
    destination_path = "noaa_data.csv"
    
    try:
        urllib.request.urlretrieve(source_url, destination_path)
        print(f"Successfully downloaded {source_url} to {destination_path}")
    except Exception as e:
        print(f"Failed to download data: {e}")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    df = pd.read_csv('bom_data.csv')
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    df.to_csv('normalized_bom_data.csv', index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import csv
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    # Minimal normalization: standardize headers to lowercase with underscores
    with open(input_path, mode="r", newline="", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        original_headers = reader.fieldnames or []
        normalized_headers = [h.strip().lower().replace(" ", "_") for h in original_headers]
    
        with open(output_path, mode="w", newline="", encoding="utf-8") as outfile:
            writer = csv.DictWriter(outfile, fieldnames=normalized_headers)
            writer.writeheader()
            for row in reader:
                normalized_row = {k.strip().lower().replace(" ", "_"): v for k, v in row.items()}
                writer.writerow(normalized_row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import pandas as pd
    from pathlib import Path
    
    input_path = Path('jma_data.csv')
    output_path = Path('normalized_jma_data.csv')
    
    if input_path.exists():
        df = pd.read_csv(input_path)
        
        # Normalize column names: strip whitespace and convert to lowercase
        df.columns = [col.strip().lower() for col in df.columns]
        
        # Define mapping from JMA specific columns to shared climate schema
        # Adjust these mappings based on actual JMA CSV headers
        column_mapping = {
            'date': 'date',
            'temperature': 'temperature_celsius',
            'precipitation': 'precipitation_mm',
            'wind_speed': 'wind_speed_mps'
        }
        
        # Filter to only columns that exist in the source file
        valid_mapping = {k: v for k, v in column_mapping.items() if k in df.columns}
        df_normalized = df[valid_mapping.keys()].rename(columns=valid_mapping)
        
        # Ensure date column is properly parsed if present
        if 'date' in df_normalized.columns:
            df_normalized['date'] = pd.to_datetime(df_normalized['date'], errors='coerce')
        
        # Write normalized output
        df_normalized.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import csv
    
    input_path = 'metoffice_data.csv'
    output_path = 'normalized_metoffice_data.csv'
    
    with open(input_path, 'r', newline='', encoding='utf-8') as infile, \
         open(output_path, 'w', newline='', encoding='utf-8') as outfile:
        
        reader = csv.DictReader(infile)
        
        # Normalize headers: lowercase and replace spaces with underscores
        original_headers = reader.fieldnames
        normalized_headers = [h.strip().lower().replace(' ', '_') for h in original_headers]
        
        writer = csv.DictWriter(outfile, fieldnames=normalized_headers)
        writer.writeheader()
        
        for row in reader:
            # Map original row to normalized schema and strip whitespace
            normalized_row = {
                new_key: row[old_key].strip()
                for old_key, new_key in zip(original_headers, normalized_headers)
            }
            writer.writerow(normalized_row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import csv
    
    with open('noaa_data.csv', 'r', newline='', encoding='utf-8') as infile, \
         open('normalized_noaa_data.csv', 'w', newline='', encoding='utf-8') as outfile:
        
        reader = csv.DictReader(infile)
        # Normalize headers: lowercase and strip whitespace
        normalized_fieldnames = [name.strip().lower() for name in reader.fieldnames] if reader.fieldnames else []
        
        writer = csv.DictWriter(outfile, fieldnames=normalized_fieldnames)
        writer.writeheader()
        
        for row in reader:
            # Normalize row values: strip whitespace and map to normalized headers
            normalized_row = {key.strip().lower(): value.strip() for key, value in row.items()}
            writer.writerow(normalized_row)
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
    output_file = "unified_climate_dataset.parquet"
    
    dataframes = [pd.read_csv(file) for file in input_files]
    merged_df = pd.concat(dataframes, ignore_index=True)
    merged_df.to_parquet(output_file, index=False)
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