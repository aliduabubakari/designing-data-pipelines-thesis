from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import urllib.request
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    with urllib.request.urlopen(url) as response:
        content = response.read()
    
    with open(output_path, "wb") as out_file:
        out_file.write(content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import urllib.request
    
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    
    with urllib.request.urlopen(url, timeout=30) as response:
        data = response.read()
    
    with open(output_path, "wb") as f:
        f.write(data)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import urllib.request
    urllib.request.urlretrieve("https://jma.go.jp/weather/stations.csv", "jma_data.csv")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import urllib.request
    urllib.request.urlretrieve("https://metoffice.gov.uk/data/stations.csv", "metoffice_data.csv")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    urllib.request.urlretrieve("ftp://noaa.gov/weather/stations.csv", "noaa_data.csv")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import pandas as pd
    
    df = pd.read_csv('bom_data.csv')
    
    column_mapping = {
        'Date': 'date',
        'Minimum temperature (°C)': 'temp_min',
        'Maximum temperature (°C)': 'temp_max',
        'Rainfall (mm)': 'rainfall',
        'Station': 'station_id'
    }
    
    df = df.rename(columns=column_mapping)
    
    if 'date' in df.columns:
        df['date'] = pd.to_datetime(df['date'], errors='coerce').dt.strftime('%Y-%m-%d')
    
    df.to_csv('normalized_bom_data.csv', index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    df = pd.read_csv('ecmwf_data.csv')
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    df.to_csv('normalized_ecmwf_data.csv', index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import pandas as pd
    
    df = pd.read_csv("jma_data.csv")
    
    column_mapping = {
        "地点番号": "station_id",
        "観測所番号": "station_id",
        "年月日": "date",
        "平均気温": "avg_temperature_c",
        "最高気温": "max_temperature_c",
        "最低気温": "min_temperature_c",
        "降水量": "precipitation_mm",
        "平均風速": "wind_speed_ms",
        "平均湿度": "humidity_pct",
        "現地気圧": "pressure_hpa",
        "海面気圧": "sea_level_pressure_hpa",
        "日照時間": "sunshine_hours",
        "降雪量": "snowfall_cm",
        "天気": "weather_code",
    }
    
    df = df.rename(columns={k: v for k, v in column_mapping.items() if k in df.columns})
    
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    
    df["source"] = "jma"
    
    schema_columns = [
        "station_id", "date", "avg_temperature_c", "max_temperature_c",
        "min_temperature_c", "precipitation_mm", "wind_speed_ms",
        "humidity_pct", "pressure_hpa", "sea_level_pressure_hpa",
        "sunshine_hours", "snowfall_cm", "weather_code", "source",
    ]
    output_columns = [c for c in schema_columns if c in df.columns]
    df = df[output_columns]
    
    df.to_csv("normalized_jma_data.csv", index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import pandas as pd
    
    df = pd.read_csv("metoffice_data.csv")
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    df.to_csv("normalized_metoffice_data.csv", index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import pandas as pd
    df = pd.read_csv('noaa_data.csv')
    df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
    df = df.dropna(how='all')
    df.to_csv('normalized_noaa_data.csv', index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
    import pandas as pd
    
    noaa = pd.read_csv("normalized_noaa_data.csv")
    ecmwf = pd.read_csv("normalized_ecmwf_data.csv")
    jma = pd.read_csv("normalized_jma_data.csv")
    metoffice = pd.read_csv("normalized_metoffice_data.csv")
    bom = pd.read_csv("normalized_bom_data.csv")
    
    unified = pd.concat([noaa, ecmwf, jma, metoffice, bom], ignore_index=True)
    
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