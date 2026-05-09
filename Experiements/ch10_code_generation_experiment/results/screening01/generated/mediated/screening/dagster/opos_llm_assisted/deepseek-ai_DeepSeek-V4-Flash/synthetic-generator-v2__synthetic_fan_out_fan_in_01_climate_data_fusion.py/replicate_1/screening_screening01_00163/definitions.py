from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import urllib.request
    import csv
    import io
    
    url = "https://bom.gov.au/observations/stations.csv"
    response = urllib.request.urlopen(url, timeout=30)
    content = response.read().decode('utf-8')
    reader = csv.reader(io.StringIO(content))
    rows = list(reader)
    with open("bom_data.csv", "w", newline='') as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import urllib.request
    import csv
    import io
    
    url = "https://ecmwf.int/data/stations.csv"
    response = urllib.request.urlopen(url)
    content = response.read().decode('utf-8')
    reader = csv.reader(io.StringIO(content))
    rows = list(reader)
    with open("ecmwf_data.csv", "w", newline='') as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import urllib.request
    import csv
    import io
    
    url = "https://jma.go.jp/weather/stations.csv"
    response = urllib.request.urlopen(url, timeout=30)
    content = response.read().decode('utf-8')
    reader = csv.reader(io.StringIO(content))
    rows = list(reader)
    with open("jma_data.csv", "w", newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import urllib.request
    import csv
    import io
    
    url = "https://metoffice.gov.uk/data/stations.csv"
    response = urllib.request.urlopen(url, timeout=30)
    content = response.read().decode('utf-8')
    reader = csv.reader(io.StringIO(content))
    rows = list(reader)
    
    with open("metoffice_data.csv", "w", newline='') as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    import csv
    import io
    
    response = urllib.request.urlopen("ftp://noaa.gov/weather/stations.csv", timeout=30)
    content = response.read().decode("utf-8")
    reader = csv.reader(io.StringIO(content))
    rows = list(reader)
    
    with open("noaa_data.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import csv
    import os
    
    input_path = 'bom_data.csv'
    output_path = 'normalized_bom_data.csv'
    
    with open(input_path, 'r') as infile, open(output_path, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow(row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import csv
    import os
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    with open(input_path, 'r') as infile, open(output_path, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow(row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import csv
    import os
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    with open(input_path, 'r') as infile, open(output_path, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow(row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import csv
    import os
    
    INPUT_FILE = "metoffice_data.csv"
    OUTPUT_FILE = "normalized_metoffice_data.csv"
    
    with open(INPUT_FILE, "r", newline="") as infile, open(OUTPUT_FILE, "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        fieldnames = ["date", "station", "temperature_c", "precipitation_mm", "wind_speed_kmh"]
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow({
                "date": row.get("date", ""),
                "station": row.get("station", ""),
                "temperature_c": row.get("temperature_c", ""),
                "precipitation_mm": row.get("precipitation_mm", ""),
                "wind_speed_kmh": row.get("wind_speed_kmh", "")
            })
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import csv
    import os
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    with open(input_path, 'r', newline='') as infile, \
         open(output_path, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        if reader.fieldnames:
            writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
            writer.writeheader()
            for row in reader:
                writer.writerow(row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
    import pandas as pd
    import os
    
    input_files = [
        "normalized_noaa_data.csv",
        "normalized_ecmwf_data.csv",
        "normalized_jma_data.csv",
        "normalized_metoffice_data.csv",
        "normalized_bom_data.csv"
    ]
    
    dfs = []
    for f in input_files:
        if os.path.exists(f):
            dfs.append(pd.read_csv(f))
    
    if dfs:
        merged = pd.concat(dfs, ignore_index=True)
        merged.to_parquet("unified_climate_dataset.parquet", index=False)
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