from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import urllib.request
    import os
    
    # Ensure deterministic behavior and minimal side effects
    source_url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    # Download CSV data from BOM API
    with urllib.request.urlopen(source_url) as response:
        data = response.read()
    
    # Write raw data to local file
    with open(output_path, 'wb') as f:
        f.write(data)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import urllib.request
    import os
    
    # Ensure deterministic output path
    output_path = "ecmwf_data.csv"
    
    # Download CSV data from ECMWF API
    urllib.request.urlretrieve("https://ecmwf.int/data/stations.csv", output_path)
    
    # Ensure file exists and is non-empty (light validation)
    assert os.path.isfile(output_path) and os.path.getsize(output_path) > 0, "Downloaded file is missing or empty"
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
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

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import urllib.request
    import os
    
    # Ensure deterministic, side-effect-light download
    source_url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    
    with urllib.request.urlopen(source_url) as response:
        with open(output_path, 'wb') as f:
            f.write(response.read())
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    import os
    
    # Ensure deterministic output path
    output_path = "noaa_data.csv"
    
    # Download CSV from NOAA FTP source
    urllib.request.urlretrieve("ftp://noaa.gov/weather/stations.csv", output_path)
    
    # Verify file exists and is non-empty
    assert os.path.isfile(output_path) and os.path.getsize(output_path) > 0, "Downloaded file is missing or empty"
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import csv
    import os
    
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    
    with open(input_path, mode='r', newline='', encoding='utf-8') as infile, \
         open(output_path, mode='w', newline='', encoding='utf-8') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = ['timestamp', 'temperature', 'humidity', 'wind_speed', 'precipitation']
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            normalized_row = {
                'timestamp': row.get('timestamp', '').strip(),
                'temperature': row.get('temperature', '').strip(),
                'humidity': row.get('humidity', '').strip(),
                'wind_speed': row.get('wind_speed', '').strip(),
                'precipitation': row.get('precipitation', '').strip()
            }
            writer.writerow(normalized_row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    
    # Load raw ECMWF data
    df = pd.read_csv("ecmwf_data.csv")
    
    # Ensure deterministic output by sorting if needed (e.g., by timestamp or index)
    if "time" in df.columns:
        df = df.sort_values("time").reset_index(drop=True)
    
    # Rename or map columns to shared climate schema (example mapping)
    # Adjust column mapping based on actual schema requirements
    shared_schema_mapping = {
        "temperature": "temp",
        "humidity": "rh",
        "wind_speed": "ws",
        "pressure": "pres",
        "time": "timestamp"
    }
    df = df.rename(columns=shared_schema_mapping)
    
    # Select only known schema columns to drop extras
    known_columns = ["timestamp", "temp", "rh", "ws", "pres"]
    df = df[[col for col in known_columns if col in df.columns]]
    
    # Save normalized data
    df.to_csv("normalized_ecmwf_data.csv", index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import csv
    import os
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    with open(input_path, mode='r', encoding='utf-8', newline='') as infile, \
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

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import csv
    import os
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    with open(input_path, mode='r', newline='', encoding='utf-8') as infile, \
         open(output_path, mode='w', newline='', encoding='utf-8') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = ['timestamp', 'temperature_celsius', 'humidity_percent', 'wind_speed_kmh']
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            normalized_row = {
                'timestamp': row.get('timestamp', '').strip(),
                'temperature_celsius': row.get('temperature', '').strip(),
                'humidity_percent': row.get('humidity', '').strip(),
                'wind_speed_kmh': row.get('wind_speed', '').strip()
            }
            writer.writerow(normalized_row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import csv
    import os
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    with open(input_path, mode='r', newline='', encoding='utf-8') as infile, \
         open(output_path, mode='w', newline='', encoding='utf-8') as outfile:
    
        reader = csv.DictReader(infile)
        fieldnames = ['timestamp', 'location', 'temperature_c', 'humidity_pct', 'pressure_hpa']
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
    
        for row in reader:
            normalized_row = {
                'timestamp': row.get('date') or row.get('timestamp', ''),
                'location': row.get('station_id') or row.get('location', ''),
                'temperature_c': row.get('temp_c', ''),
                'humidity_pct': row.get('humidity', ''),
                'pressure_hpa': row.get('pressure', '')
            }
            writer.writerow(normalized_row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
    import pandas as pd
    
    # Read all normalized climate datasets
    noaa = pd.read_csv("normalized_noaa_data.csv")
    ecmwf = pd.read_csv("normalized_ecmwf_data.csv")
    jma = pd.read_csv("normalized_jma_data.csv")
    metoffice = pd.read_csv("normalized_metoffice_data.csv")
    bom = pd.read_csv("normalized_bom_data.csv")
    
    # Concatenate all datasets into one
    unified = pd.concat([noaa, ecmwf, jma, metoffice, bom], ignore_index=True)
    
    # Save the unified dataset as Parquet
    unified.to_parquet("unified_climate_dataset.parquet", index=False)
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