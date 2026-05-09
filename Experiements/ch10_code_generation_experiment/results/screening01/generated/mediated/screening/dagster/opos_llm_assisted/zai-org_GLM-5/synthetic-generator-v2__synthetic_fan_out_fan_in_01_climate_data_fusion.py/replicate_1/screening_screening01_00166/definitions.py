from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import urllib.request
    
    source_url = "https://bom.gov.au/observations/stations.csv"
    output_filename = "bom_data.csv"
    
    urllib.request.urlretrieve(source_url, output_filename)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import requests
    
    source_url = "https://ecmwf.int/data/stations.csv"
    destination_path = "ecmwf_data.csv"
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    with open(destination_path, 'wb') as f:
        f.write(response.content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import urllib.request
    import os
    
    # Configuration from task definition
    source_url = "https://jma.go.jp/weather/stations.csv"
    output_file = "jma_data.csv"
    timeout_seconds = 30
    
    # Download JMA weather station data
    request = urllib.request.Request(source_url, headers={"User-Agent": "JMA-Downloader/1.0"})
    with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
        content = response.read()
    
    # Write to local filesystem
    with open(output_file, "wb") as f:
        f.write(content)
    
    # Log completion
    print(f"Downloaded {len(content)} bytes to {output_file}")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import urllib.request
    
    source_url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    
    with urllib.request.urlopen(source_url) as response:
        content = response.read()
    
    with open(output_path, 'wb') as f:
        f.write(content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    
    source_url = "ftp://noaa.gov/weather/stations.csv"
    destination_path = "noaa_data.csv"
    
    urllib.request.urlretrieve(source_url, destination_path)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import csv
    
    # Read input BOM raw data
    with open('bom_data.csv', 'r', newline='', encoding='utf-8') as infile:
        reader = csv.DictReader(infile)
        rows = list(reader)
        original_fields = reader.fieldnames or []
    
    # Normalize column names: lowercase, strip whitespace, replace spaces with underscores
    normalized_fields = [f.strip().lower().replace(' ', '_') for f in original_fields]
    
    # Normalize row values: strip whitespace, handle empty strings
    normalized_rows = []
    for row in rows:
        normalized_row = {}
        for old_key, value in row.items():
            new_key = old_key.strip().lower().replace(' ', '_')
            normalized_row[new_key] = value.strip() if value else ''
        normalized_rows.append(normalized_row)
    
    # Write normalized output
    with open('normalized_bom_data.csv', 'w', newline='', encoding='utf-8') as outfile:
        writer = csv.DictWriter(outfile, fieldnames=normalized_fields)
        writer.writeheader()
        writer.writerows(normalized_rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    
    # Read raw ECMWF data from input file
    df = pd.read_csv('ecmwf_data.csv')
    
    # Normalize column names to lowercase with underscores
    df.columns = df.columns.str.lower().str.replace(' ', '_')
    
    # Convert timestamp column to datetime if present
    if 'timestamp' in df.columns:
        df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
    
    # Write normalized data to output file
    df.to_csv('normalized_ecmwf_data.csv', index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import pandas as pd
    
    # Read raw JMA data from input file
    df = pd.read_csv('jma_data.csv')
    
    # Normalize column names: lowercase, strip whitespace, replace spaces with underscores
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    
    # Standardize date column if present (JMA often uses Japanese date formats)
    date_columns = [col for col in df.columns if 'date' in col or '日付' in col]
    for col in date_columns:
        df[col] = pd.to_datetime(df[col], errors='coerce').dt.strftime('%Y-%m-%d')
    
    # Clean string columns: strip whitespace and handle nulls
    for col in df.select_dtypes(include=['object']).columns:
        df[col] = df[col].astype(str).str.strip()
        df[col] = df[col].replace('nan', '')
    
    # Ensure numeric columns have proper types
    numeric_keywords = ['temp', 'temperature', 'precipitation', 'humidity', 'wind', 'pressure', '気温', '降水量', '湿度']
    for col in df.columns:
        if any(keyword in col for keyword in numeric_keywords):
            df[col] = pd.to_numeric(df[col], errors='coerce')
    
    # Write normalized data to output file
    df.to_csv('normalized_jma_data.csv', index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import csv
    
    input_path = 'metoffice_data.csv'
    output_path = 'normalized_metoffice_data.csv'
    
    with open(input_path, mode='r', newline='', encoding='utf-8') as infile, \
         open(output_path, mode='w', newline='', encoding='utf-8') as outfile:
        
        reader = csv.DictReader(infile)
        
        # Normalize fieldnames: lowercase and replace spaces with underscores
        normalized_fieldnames = [field.strip().lower().replace(' ', '_') for field in reader.fieldnames]
        
        writer = csv.DictWriter(outfile, fieldnames=normalized_fieldnames)
        writer.writeheader()
        
        for row in reader:
            normalized_row = {k.strip().lower().replace(' ', '_'): v for k, v in row.items()}
            writer.writerow(normalized_row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import pandas as pd
    
    # Read the raw NOAA data from the input file path
    df = pd.read_csv('noaa_data.csv')
    
    # Normalize column names: strip whitespace and convert to lowercase
    df.columns = [col.strip().lower() for col in df.columns]
    
    # Perform basic data cleaning: remove fully duplicate rows
    df = df.drop_duplicates()
    
    # Write the normalized dataframe to the output file path
    df.to_csv('normalized_noaa_data.csv', index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
    import pandas as pd
    
    df_noaa = pd.read_csv('normalized_noaa_data.csv')
    df_ecmwf = pd.read_csv('normalized_ecmwf_data.csv')
    df_jma = pd.read_csv('normalized_jma_data.csv')
    df_metoffice = pd.read_csv('normalized_metoffice_data.csv')
    df_bom = pd.read_csv('normalized_bom_data.csv')
    
    merged_df = pd.concat([df_noaa, df_ecmwf, df_jma, df_metoffice, df_bom], ignore_index=True)
    merged_df.to_parquet('unified_climate_dataset.parquet')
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