from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import urllib.request
    import shutil
    import os
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = os.path.join(".", "bom_data.csv")
    
    with urllib.request.urlopen(url) as response, open(output_path, 'wb') as out_file:
        shutil.copyfileobj(response, out_file)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import urllib.request
    import shutil
    import os
    
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    temp_path = output_path + ".tmp"
    
    req = urllib.request.Request(url, method='GET')
    with urllib.request.urlopen(req, timeout=30) as response:
        with open(temp_path, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)
    
    os.replace(temp_path, output_path)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import urllib.request
    import shutil
    import os
    
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = "jma_data.csv"
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with urllib.request.urlopen(url) as response, open(output_path, 'wb') as out_file:
        shutil.copyfileobj(response, out_file)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import urllib.request
    import shutil
    import os
    
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    temp_path = output_path + ".tmp"
    
    req = urllib.request.Request(url, method='GET')
    with urllib.request.urlopen(req, timeout=30) as response:
        with open(temp_path, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)
    
    os.replace(temp_path, output_path)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import urllib.request
    import shutil
    import os
    
    url = "ftp://noaa.gov/weather/stations.csv"
    output_path = os.path.join(".", "noaa_data.csv")
    
    with urllib.request.urlopen(url) as response, open(output_path, 'wb') as out_file:
        shutil.copyfileobj(response, out_file)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import csv
    import os
    
    input_path = os.path.join(".", "bom_data.csv")
    output_path = os.path.join(".", "normalized_bom_data.csv")
    
    with open(input_path, "r", newline="") as infile:
        reader = csv.DictReader(infile)
        rows = list(reader)
    
    with open(output_path, "w", newline="") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import pandas as pd
    df = pd.read_csv("ecmwf_data.csv")
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    df.to_csv("normalized_ecmwf_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import csv
    import os
    
    input_path = os.path.join(".", "jma_data.csv")
    output_path = os.path.join(".", "normalized_jma_data.csv")
    
    with open(input_path, "r", newline="", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        rows = list(reader)
    
    with open(output_path, "w", newline="", encoding="utf-8") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import pandas as pd
    
    df = pd.read_csv("metoffice_data.csv")
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    df.to_csv("normalized_metoffice_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import csv
    from datetime import datetime
    
    with open("noaa_data.csv", newline="") as infile, open("normalized_noaa_data.csv", "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        fieldnames = ["station_id", "date", "temperature_c", "precipitation_mm", "wind_speed_kmh"]
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow({
                "station_id": row.get("station_id", "").strip(),
                "date": datetime.strptime(row.get("date", ""), "%Y-%m-%d").strftime("%Y-%m-%d"),
                "temperature_c": float(row.get("temperature_c", 0)),
                "precipitation_mm": float(row.get("precipitation_mm", 0)),
                "wind_speed_kmh": float(row.get("wind_speed_kmh", 0))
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
    output_file = "unified_climate_dataset.parquet"
    
    dfs = []
    for f in input_files:
        if os.path.exists(f):
            dfs.append(pd.read_csv(f))
    
    if dfs:
        merged = pd.concat(dfs, ignore_index=True)
        merged.to_parquet(output_file, index=False)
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