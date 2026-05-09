from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import urllib.request
    url = "https://bom.gov.au/observations/stations.csv"
    local_path = "bom_data.csv"
    urllib.request.urlretrieve(url, local_path)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import urllib.request
    
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    
    with urllib.request.urlopen(url) as response:
        with open(output_path, "wb") as f:
            f.write(response.read())
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import urllib.request
    import urllib.error
    import time
    
    url = "https://jma.go.jp/weather/stations.csv"
    output_path = "jma_data.csv"
    max_attempts = 3
    delay = 300
    
    for attempt in range(1, max_attempts + 1):
        try:
            with urllib.request.urlopen(url, timeout=60) as response, open(output_path, "wb") as f:
                f.write(response.read())
            break
        except (urllib.error.URLError, urllib.error.HTTPError, OSError) as e:
            if attempt == max_attempts:
                raise
            time.sleep(delay)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import urllib.request
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    with urllib.request.urlopen(url) as resp:
        content = resp.read()
    with open(output_path, "wb") as f:
        f.write(content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    source_url = "ftp://noaa.gov/weather/stations.csv"
    dest_path = "noaa_data.csv"
    with urllib.request.urlopen(source_url) as response, open(dest_path, "wb") as out_file:
        out_file.write(response.read())
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import pandas as pd
    df = pd.read_csv("bom_data.csv")
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]
    for col in df.select_dtypes(include="number").columns:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.fillna(0)
    df.to_csv("normalized_bom_data.csv", index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    df = pd.read_csv(input_path)
    
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]
    
    ecmwf_to_standard = {
        "t2m": "temperature_2m",
        "tp": "total_precipitation",
        "u10": "wind_u_10m",
        "v10": "wind_v_10m",
        "msl": "mean_sea_level_pressure",
        "tcwv": "total_column_water_vapour",
        "10d": "wind_direction_10m",
        "time": "datetime"
    }
    df = df.rename(columns=ecmwf_to_standard)
    
    for col in df.columns:
        if col in ["temperature_2m", "total_precipitation", "wind_u_10m", "wind_v_10m", "mean_sea_level_pressure", "total_column_water_vapour"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        elif col == "datetime":
            df[col] = pd.to_datetime(df[col], errors="coerce")
    
    standard_order = ["datetime", "latitude", "longitude", "temperature_2m", "total_precipitation", "wind_u_10m", "wind_v_10m", "mean_sea_level_pressure"]
    final_cols = [c for c in standard_order if c in df.columns] + [c for c in df.columns if c not in standard_order]
    df = df[final_cols]
    
    df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import pandas as pd
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    df = pd.read_csv(input_path)
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    df = df.fillna("")
    df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import csv
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    target_schema = ["date", "location", "temperature_c", "humidity_pct", "precipitation_mm"]
    
    with open(input_path, mode="r", newline="", encoding="utf-8") as fin, \
         open(output_path, mode="w", newline="", encoding="utf-8") as fout:
        reader = csv.DictReader(fin)
        writer = csv.DictWriter(fout, fieldnames=target_schema)
        writer.writeheader()
        for row in reader:
            normalized = {col: row.get(col, "").strip() for col in target_schema}
            writer.writerow(normalized)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import csv
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    with open(input_path, mode="r", newline="", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        headers = [h.strip().lower().replace(" ", "_") for h in reader.fieldnames]
        rows = []
        for row in reader:
            cleaned = {h: (v.strip() if isinstance(v, str) else v) for h, v in zip(headers, row.values())}
            rows.append(cleaned)
    
    with open(output_path, mode="w", newline="", encoding="utf-8") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=headers)
        writer.writeheader()
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
    import pandas as pd
    input_files = ["normalized_noaa_data.csv", "normalized_ecmwf_data.csv", "normalized_jma_data.csv", "normalized_metoffice_data.csv", "normalized_bom_data.csv"]
    output_file = "unified_climate_dataset.parquet"
    frames = [pd.read_csv(f) for f in input_files]
    unified_df = pd.concat(frames, ignore_index=True)
    unified_df.to_parquet(output_file, index=False)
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