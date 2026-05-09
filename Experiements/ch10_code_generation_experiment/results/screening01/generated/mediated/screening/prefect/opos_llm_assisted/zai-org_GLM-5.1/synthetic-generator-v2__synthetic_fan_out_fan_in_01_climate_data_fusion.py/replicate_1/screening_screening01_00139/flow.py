from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import urllib.request
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    with urllib.request.urlopen(url) as response:
        content = response.read()
    
    with open(output_path, "wb") as out_file:
        out_file.write(content)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import urllib.request
    urllib.request.urlretrieve("https://ecmwf.int/data/stations.csv", "ecmwf_data.csv")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import urllib.request
    urllib.request.urlretrieve("https://jma.go.jp/weather/stations.csv", "jma_data.csv")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import urllib.request
    urllib.request.urlretrieve("https://metoffice.gov.uk/data/stations.csv", "metoffice_data.csv")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import urllib.request
    urllib.request.urlretrieve("ftp://noaa.gov/weather/stations.csv", "noaa_data.csv")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    
    df = pd.read_csv("bom_data.csv")
    
    column_mapping = {
        "station_id": "station_id",
        "Station_ID": "station_id",
        "station_number": "station_id",
        "date": "date",
        "Date": "date",
        "observation_date": "date",
        "max_temp": "max_temp_c",
        "Maximum temperature (°C)": "max_temp_c",
        "Min temperature (°C)": "min_temp_c",
        "min_temp": "min_temp_c",
        "rainfall": "rainfall_mm",
        "Rainfall (mm)": "rainfall_mm",
        "precipitation": "rainfall_mm",
        "humidity": "humidity_pct",
        "Relative humidity (%)": "humidity_pct",
        "wind_speed": "wind_speed_kph",
        "Wind speed (km/h)": "wind_speed_kph",
    }
    
    existing_mapping = {k: v for k, v in column_mapping.items() if k in df.columns}
    df = df.rename(columns=existing_mapping)
    
    shared_schema_columns = ["station_id", "date", "max_temp_c", "min_temp_c", "rainfall_mm", "humidity_pct", "wind_speed_kph"]
    for col in shared_schema_columns:
        if col not in df.columns:
            df[col] = pd.NA
    
    df = df[[col for col in shared_schema_columns if col in df.columns]]
    
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    
    df.to_csv("normalized_bom_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import pandas as pd
    
    df = pd.read_csv('ecmwf_data.csv')
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    df.to_csv('normalized_ecmwf_data.csv', index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import pandas as pd
    
    df = pd.read_csv("jma_data.csv")
    
    column_mapping = {
        "地点": "station_name",
        "年月日": "date",
        "気温(℃)": "temperature_c",
        "降水量(mm)": "precipitation_mm",
        "風速(m/s)": "wind_speed_ms",
        "湿度(%)": "humidity_pct",
        "現地気圧(hPa)": "pressure_hpa",
        "station": "station_name",
        "date": "date",
        "temperature": "temperature_c",
        "precipitation": "precipitation_mm",
        "wind_speed": "wind_speed_ms",
        "humidity": "humidity_pct",
        "pressure": "pressure_hpa",
    }
    
    df = df.rename(columns={k: v for k, v in column_mapping.items() if k in df.columns})
    
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    
    df["source"] = "JMA"
    
    df.to_csv("normalized_jma_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import pandas as pd
    
    df = pd.read_csv('metoffice_data.csv')
    df.columns = [col.strip().lower().replace(' ', '_').replace('(', '').replace(')', '') for col in df.columns]
    df.to_csv('normalized_metoffice_data.csv', index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import pandas as pd
    
    df = pd.read_csv("noaa_data.csv")
    
    column_mapping = {
        "DATE": "date",
        "TMAX": "temperature_max",
        "TMIN": "temperature_min",
        "PRCP": "precipitation"
    }
    
    df.rename(columns={k: v for k, v in column_mapping.items() if k in df.columns}, inplace=True)
    
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
    
    for col in ["temperature_max", "temperature_min", "precipitation"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce") / 10.0
    
    df.to_csv("normalized_noaa_data.csv", index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def merge_climate_data():
    import pandas as pd
    
    noaa = pd.read_csv("normalized_noaa_data.csv")
    ecmwf = pd.read_csv("normalized_ecmwf_data.csv")
    jma = pd.read_csv("normalized_jma_data.csv")
    metoffice = pd.read_csv("normalized_metoffice_data.csv")
    bom = pd.read_csv("normalized_bom_data.csv")
    
    unified = pd.concat([noaa, ecmwf, jma, metoffice, bom], ignore_index=True)
    unified.to_parquet("unified_climate_dataset.parquet")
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