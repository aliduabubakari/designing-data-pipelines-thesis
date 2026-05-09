from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import requests
    import csv
    
    response = requests.get("https://bom.gov.au/observations/stations.csv")
    response.raise_for_status()
    data = response.text.splitlines()
    with open("bom_data.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(csv.reader(data))
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import requests
    import csv
    
    url = "https://ecmwf.int/data/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    data = response.text
    with open("ecmwf_data.csv", "w", newline="") as f:
        f.write(data)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import requests
    import csv
    
    url = "https://jma.go.jp/weather/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    
    with open("jma_data.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        reader = csv.reader(response.text.splitlines())
        for row in reader:
            writer.writerow(row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import requests
    import csv
    
    response = requests.get("https://metoffice.gov.uk/data/stations.csv")
    response.raise_for_status()
    data = response.text
    with open("metoffice_data.csv", "w", newline="") as f:
        f.write(data)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import ftplib
    import csv
    
    ftp = ftplib.FTP('noaa.gov')
    ftp.login()
    with open('stations.csv', 'wb') as f:
        ftp.retrbinary('RETR weather/stations.csv', f.write)
    ftp.quit()
    
    with open('stations.csv', 'r') as source, open('noaa_data.csv', 'w', newline='') as dest:
        reader = csv.reader(source)
        writer = csv.writer(dest)
        for row in reader:
            writer.writerow(row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    
    bom_df = pd.read_csv('bom_data.csv')
    normalized_df = bom_df.rename(columns={
        'station_id': 'station_id',
        'date': 'date',
        'precipitation': 'precipitation',
        'max_temp': 'max_temperature',
        'min_temp': 'min_temperature'
    })
    normalized_df.to_csv('normalized_bom_data.csv', index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import pandas as pd
    
    ecmwf_df = pd.read_csv('ecmwf_data.csv')
    normalized_df = ecmwf_df.rename(columns={
        'time': 'timestamp',
        'latitude': 'lat',
        'longitude': 'lon',
        't2m': 'temperature_2m',
        'tp': 'total_precipitation'
    })
    normalized_df['timestamp'] = pd.to_datetime(normalized_df['timestamp'])
    normalized_df.to_csv('normalized_ecmwf_data.csv', index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import pandas as pd
    df = pd.read_csv('jma_data.csv')
    df_normalized = df.rename(columns={'date': 'timestamp', 'temperature': 'temp_celsius', 'precipitation': 'precip_mm'})
    df_normalized['timestamp'] = pd.to_datetime(df_normalized['timestamp'])
    df_normalized.to_csv('normalized_jma_data.csv', index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import pandas as pd
    
    metoffice_raw = pd.read_csv("metoffice_data.csv")
    normalized_metoffice = metoffice_raw.rename(columns={
        "station_id": "station_id",
        "date": "date",
        "tmax": "max_temp",
        "tmin": "min_temp",
        "rain": "precipitation"
    })
    normalized_metoffice.to_csv("normalized_metoffice_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import pandas as pd
    
    df = pd.read_csv('noaa_data.csv')
    df['date'] = pd.to_datetime(df['date'])
    df['temperature'] = df['temperature'].astype(float)
    df['station_id'] = df['station_id'].astype(str)
    df.to_csv('normalized_noaa_data.csv', index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def merge_climate_data():
    import pandas as pd
    import os
    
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