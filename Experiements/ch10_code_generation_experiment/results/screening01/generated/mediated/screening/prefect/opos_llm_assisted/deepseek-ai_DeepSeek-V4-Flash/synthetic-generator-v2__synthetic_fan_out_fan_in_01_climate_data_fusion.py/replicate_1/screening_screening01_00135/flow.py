from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import urllib.request
    import csv
    import io
    
    response = urllib.request.urlopen('https://bom.gov.au/observations/stations.csv', timeout=30)
    content = response.read().decode('utf-8')
    reader = csv.reader(io.StringIO(content))
    rows = list(reader)
    with open('bom_data.csv', 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import urllib.request
    import csv
    import io
    
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    
    response = urllib.request.urlopen(url)
    content = response.read().decode('utf-8')
    reader = csv.reader(io.StringIO(content))
    rows = list(reader)
    
    with open(output_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import urllib.request
    import csv
    import io
    
    response = urllib.request.urlopen("https://jma.go.jp/weather/stations.csv", timeout=30)
    content = response.read().decode("utf-8")
    reader = csv.reader(io.StringIO(content))
    rows = list(reader)
    with open("jma_data.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import requests
    import csv
    import io
    from pathlib import Path
    
    response = requests.get("https://metoffice.gov.uk/data/stations.csv", timeout=30)
    response.raise_for_status()
    
    content = response.content.decode("utf-8")
    reader = csv.DictReader(io.StringIO(content))
    
    output_path = Path("metoffice_data.csv")
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=reader.fieldnames)
        writer.writeheader()
        writer.writerows(reader)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import urllib.request
    import shutil
    import os
    
    source_url = "ftp://noaa.gov/weather/stations.csv"
    output_path = "noaa_data.csv"
    
    with urllib.request.urlopen(source_url) as response, open(output_path, 'wb') as out_file:
        shutil.copyfileobj(response, out_file)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import csv
    import os
    
    INPUT_FILE = "bom_data.csv"
    OUTPUT_FILE = "normalized_bom_data.csv"
    
    with open(INPUT_FILE, "r", newline="") as infile, open(OUTPUT_FILE, "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        if fieldnames:
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                writer.writerow(row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import csv
    import os
    
    INPUT_FILE = "ecmwf_data.csv"
    OUTPUT_FILE = "normalized_ecmwf_data.csv"
    
    with open(INPUT_FILE, "r", newline="") as infile, open(OUTPUT_FILE, "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow(row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import csv
    import os
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    with open(input_path, "r", newline="") as infile, open(output_path, "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        if reader.fieldnames:
            writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
            writer.writeheader()
            for row in reader:
                writer.writerow(row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import csv
    import os
    
    INPUT_FILE = "metoffice_data.csv"
    OUTPUT_FILE = "normalized_metoffice_data.csv"
    
    with open(INPUT_FILE, "r") as infile, open(OUTPUT_FILE, "w", newline="") as outfile:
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

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import csv
    import os
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    with open(input_path, 'r', newline='') as infile, open(output_path, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = ['station_id', 'date', 'temperature', 'precipitation', 'wind_speed']
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow({
                'station_id': row.get('station_id', '').strip(),
                'date': row.get('date', '').strip(),
                'temperature': row.get('temperature', '').strip(),
                'precipitation': row.get('precipitation', '').strip(),
                'wind_speed': row.get('wind_speed', '').strip()
            })
    return python_task

@task(retries=2, retry_delay_seconds=300)
def merge_climate_data():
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