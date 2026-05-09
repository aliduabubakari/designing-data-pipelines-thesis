from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import urllib.request
    import os
    
    # Ensure output directory exists
    os.makedirs(os.path.dirname("bom_data.csv"), exist_ok=True)
    
    # Download CSV from BOM API
    urllib.request.urlretrieve("https://bom.gov.au/observations/stations.csv", "bom_data.csv")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import urllib.request
    import os
    
    # Ensure deterministic output path
    output_path = "ecmwf_data.csv"
    
    # Download CSV data from ECMWF API
    urllib.request.urlretrieve("https://ecmwf.int/data/stations.csv", output_path)
    
    # Verify file exists and is non-empty (lightweight side-effect for safety)
    assert os.path.isfile(output_path) and os.path.getsize(output_path) > 0, "Downloaded file is missing or empty"
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import urllib.request
    import os
    
    # Ensure deterministic, side-effect-light download
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = "jma_data.csv"
    
    with urllib.request.urlopen(url) as response:
        with open(output_path, 'wb') as f:
            f.write(response.read())
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import urllib.request
    import os
    
    # Ensure deterministic output path
    output_path = "metoffice_data.csv"
    
    # Download CSV data from MetOffice API
    with urllib.request.urlopen("https://metoffice.gov.uk/data/stations.csv") as response:
        with open(output_path, "wb") as f:
            f.write(response.read())
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import urllib.request
    import os
    
    # Ensure output directory exists
    os.makedirs('.', exist_ok=True)
    
    # Download NOAA weather station data
    urllib.request.urlretrieve('ftp://noaa.gov/weather/stations.csv', 'noaa_data.csv')
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    
    # Load raw BOM data
    df = pd.read_csv("bom_data.csv")
    
    # Ensure deterministic output: sort columns and rows
    df = df.sort_index(axis=1)
    df = df.sort_values(by=df.columns.tolist()).reset_index(drop=True)
    
    # Save normalized data
    df.to_csv("normalized_bom_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import pandas as pd
    
    # Load raw ECMWF data
    df = pd.read_csv("ecmwf_data.csv")
    
    # Ensure deterministic output by sorting if a time or index column exists
    if "time" in df.columns:
        df = df.sort_values("time").reset_index(drop=True)
    
    # Minimal normalization: select and rename columns to match shared climate schema
    # Assuming shared schema expects: time, latitude, longitude, temperature, precipitation
    # Adjust column mapping based on actual raw data structure if needed
    normalized_df = df.rename(columns={
        col: col.lower().strip() for col in df.columns
    }).rename(columns={
        "temp": "temperature",
        "precip": "precipitation"
    })[["time", "latitude", "longitude", "temperature", "precipitation"]]
    
    # Save normalized data
    normalized_df.to_csv("normalized_ecmwf_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import csv
    import os
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    with open(input_path, mode='r', encoding='utf-8') as infile, \
         open(output_path, mode='w', encoding='utf-8', newline='') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = ['timestamp', 'temperature_celsius', 'humidity_percent', 'wind_speed_kmh']
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            normalized_row = {
                'timestamp': row.get('datetime', '').strip(),
                'temperature_celsius': row.get('temp', '').strip(),
                'humidity_percent': row.get('humidity', '').strip(),
                'wind_speed_kmh': row.get('wind', '').strip()
            }
            writer.writerow(normalized_row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import pandas as pd
    
    # Load raw MetOffice data
    df = pd.read_csv("metoffice_data.csv")
    
    # Ensure deterministic output by sorting if needed (e.g., by timestamp or index)
    if "timestamp" in df.columns:
        df = df.sort_values("timestamp").reset_index(drop=True)
    
    # Minimal normalization: ensure consistent column names and types
    # Assuming shared climate schema expects: timestamp, temperature, humidity, location
    # Adjust based on actual known schema; here we pass through with minimal safe assumptions
    # If additional mapping is required, it would be specified—but none is given
    
    # Write normalized output
    df.to_csv("normalized_metoffice_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import pandas as pd
    
    # Load raw NOAA data
    df = pd.read_csv("noaa_data.csv")
    
    # Rename columns to match shared climate schema (example mapping)
    column_mapping = {
        "DATE": "date",
        "TMAX": "max_temperature",
        "TMIN": "min_temperature",
        "PRCP": "precipitation",
        "STATION": "station_id"
    }
    df = df.rename(columns=column_mapping)
    
    # Ensure only required columns are kept (based on shared schema)
    required_columns = ["date", "station_id", "max_temperature", "min_temperature", "precipitation"]
    df = df[required_columns]
    
    # Save normalized data
    df.to_csv("normalized_noaa_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def merge_climate_data():
    import pandas as pd
    
    # Load all normalized climate datasets
    noaa_df = pd.read_csv("normalized_noaa_data.csv")
    ecmwf_df = pd.read_csv("normalized_ecmwf_data.csv")
    jma_df = pd.read_csv("normalized_jma_data.csv")
    metoffice_df = pd.read_csv("normalized_metoffice_data.csv")
    bom_df = pd.read_csv("normalized_bom_data.csv")
    
    # Concatenate all datasets into one unified DataFrame
    unified_df = pd.concat([noaa_df, ecmwf_df, jma_df, metoffice_df, bom_df], ignore_index=True)
    
    # Save the unified dataset as Parquet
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