from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import urllib.request
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    try:
        with urllib.request.urlopen(url) as response:
            data = response.read()
        with open(output_path, "wb") as f:
            f.write(data)
    except Exception:
        raise
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import urllib.request
    
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            with open(output_path, "wb") as out_file:
                out_file.write(response.read())
    except Exception as e:
        raise RuntimeError(f"Failed to download ECMWF data: {e}")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import urllib.request
    
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = "jma_data.csv"
    
    urllib.request.urlretrieve(url, output_path)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import urllib.request
    
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    
    with urllib.request.urlopen(url) as response:
        with open(output_path, "wb") as file:
            file.write(response.read())
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    source_url = "ftp://noaa.gov/weather/stations.csv"
    output_path = "noaa_data.csv"
    urllib.request.urlretrieve(source_url, output_path)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import csv
    import os
    
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    output_dir = os.path.dirname(output_path)
    
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    
    schema_fields = ["location_id", "observation_time", "temperature_celsius", "humidity_percent"]
    
    with open(input_path, "r", newline="", encoding="utf-8") as infile, open(output_path, "w", newline="", encoding="utf-8") as outfile:
        reader = csv.DictReader(infile)
        writer = csv.DictWriter(outfile, fieldnames=schema_fields)
        writer.writeheader()
        for row in reader:
            writer.writerow({
                "location_id": row.get("station_id", ""),
                "observation_time": row.get("date", ""),
                "temperature_celsius": row.get("temp", ""),
                "humidity_percent": row.get("humidity", "")
            })
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import csv
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    try:
        with open(input_path, 'r', newline='', encoding='utf-8') as infile:
            reader = csv.DictReader(infile)
            if not reader.fieldnames:
                raise ValueError("Input file is empty or missing headers")
            
            normalized_headers = [header.strip().lower() for header in reader.fieldnames]
            header_map = dict(zip(reader.fieldnames, normalized_headers))
            
            with open(output_path, 'w', newline='', encoding='utf-8') as outfile:
                writer = csv.DictWriter(outfile, fieldnames=normalized_headers)
                writer.writeheader()
                
                for row in reader:
                    normalized_row = {
                        header_map[key]: (value.strip() if isinstance(value, str) else value)
                        for key, value in row.items()
                    }
                    writer.writerow(normalized_row)
        
        print("Normalization completed successfully")
    
    except FileNotFoundError:
        raise RuntimeError(f"Input file not found: {input_path}")
    except Exception as e:
        raise RuntimeError(f"Normalization failed: {e}")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import csv
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    with open(input_path, "r", encoding="utf-8", newline="") as infile:
        reader = csv.DictReader(infile)
        fieldnames = [col.strip().lower() for col in reader.fieldnames] if reader.fieldnames else []
        rows = [{k.strip().lower(): (v.strip() if v else "") for k, v in row.items()} for row in reader]
    
    with open(output_path, "w", encoding="utf-8", newline="") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import csv
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    with open(input_path, 'r', newline='', encoding='utf-8') as infile:
        reader = csv.DictReader(infile)
        fieldnames = [f.strip().lower() for f in reader.fieldnames]
        rows = [{k.strip().lower(): v.strip() if v else '' for k, v in row.items()} for row in reader]
    
    with open(output_path, 'w', newline='', encoding='utf-8') as outfile:
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import csv
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    with open(input_path, 'r', newline='', encoding='utf-8') as infile:
        reader = csv.DictReader(infile)
        fieldnames = [str(f).strip().lower() for f in (reader.fieldnames or [])]
        rows = list(reader)
    
    with open(output_path, 'w', newline='', encoding='utf-8') as outfile:
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({str(k).strip().lower(): v for k, v in row.items()})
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
    output_file = "unified_climate_dataset.parquet"
    
    dfs = [pd.read_csv(f) for f in input_files]
    if dfs:
        merged = pd.concat(dfs, ignore_index=True)
    else:
        merged = pd.DataFrame()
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