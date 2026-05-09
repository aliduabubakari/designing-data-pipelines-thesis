from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import urllib.request
    import urllib.error
    import time
    
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    max_attempts = 3
    delay_seconds = 300
    
    for attempt in range(max_attempts):
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                with open(output_path, "wb") as f:
                    f.write(response.read())
            break
        except (urllib.error.URLError, TimeoutError, OSError):
            if attempt < max_attempts - 1:
                time.sleep(delay_seconds)
            else:
                raise
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import urllib.request
    import urllib.error
    import time
    
    url = "https://ecmwf.int/data/stations.csv"
    output_path = "ecmwf_data.csv"
    max_attempts = 3
    delay_seconds = 300
    
    for attempt in range(1, max_attempts + 1):
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                with open(output_path, "wb") as f:
                    f.write(response.read())
            break
        except (urllib.error.URLError, urllib.error.HTTPError, OSError, TimeoutError):
            if attempt == max_attempts:
                raise
            time.sleep(delay_seconds)
    return python_task

@task(retries=2, retry_delay_seconds=300)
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
            with urllib.request.urlopen(url, timeout=60) as response:
                with open(output_path, "wb") as f:
                    f.write(response.read())
            break
        except (urllib.error.URLError, OSError, TimeoutError):
            if attempt == max_attempts:
                raise
            time.sleep(delay)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import urllib.request
    import urllib.error
    import time
    
    url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    max_attempts = 3
    delay_seconds = 300
    
    for attempt in range(1, max_attempts + 1):
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                data = response.read()
            with open(output_path, "wb") as f:
                f.write(data)
            break
        except (urllib.error.URLError, OSError) as e:
            if attempt == max_attempts:
                raise
            time.sleep(delay_seconds)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import urllib.request
    urllib.request.urlretrieve("ftp://noaa.gov/weather/stations.csv", "noaa_data.csv")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    df = pd.read_csv(input_path)
    df.columns = [c.strip().lower().replace(' ', '_').replace('-', '_').strip('_') for c in df.columns]
    for col in df.columns:
        if df[col].dtype == 'object':
            df[col] = df[col].str.strip()
    df.dropna(how='all', inplace=True)
    df.fillna('', inplace=True)
    df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import csv
    import os
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    if not os.path.isfile(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
    with open(input_path, "r", newline="", encoding="utf-8") as fin, \
         open(output_path, "w", newline="", encoding="utf-8") as fout:
        reader = csv.DictReader(fin)
        if reader.fieldnames is None:
            raise ValueError("Input CSV is empty or has no header")
        out_fields = [h.strip().lower().replace(" ", "_") for h in reader.fieldnames]
        writer = csv.DictWriter(fout, fieldnames=out_fields)
        writer.writeheader()
        for row in reader:
            normalized_row = {k.strip().lower().replace(" ", "_"): (v.strip() if v else "") for k, v in row.items()}
            writer.writerow(normalized_row)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import csv
    import os
    
    input_path = os.path.join(".", "jma_data.csv")
    output_path = os.path.join(".", "normalized_jma_data.csv")
    
    with open(input_path, "r", newline="", encoding="utf-8") as f_in:
        reader = csv.DictReader(f_in)
        rows = list(reader)
    
    if rows:
        normalized = []
        for row in rows:
            norm_row = {}
            for k, v in row.items():
                key = k.strip().lower().replace(" ", "_")
                val = v.strip() if isinstance(v, str) else v
                try:
                    val = float(val)
                except (ValueError, TypeError):
                    pass
                norm_row[key] = val
            normalized.append(norm_row)
    
        with open(output_path, "w", newline="", encoding="utf-8") as f_out:
            writer = csv.DictWriter(f_out, fieldnames=normalized[0].keys())
            writer.writeheader()
            writer.writerows(normalized)
    else:
        with open(output_path, "w", newline="", encoding="utf-8") as f_out:
            pass
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import pandas as pd
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    df = pd.read_csv(input_path)
    
    # Standardize column names to match shared climate schema conventions
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    
    # Ensure date column is datetime format
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
    
    # Cast numeric columns to float for consistency
    numeric_cols = df.select_dtypes(include="number").columns
    df[numeric_cols] = df[numeric_cols].astype(float)
    
    df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import pandas as pd
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    df = pd.read_csv(input_path)
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    df = df.replace(r'^\s+$', '', regex=True)
    df.to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def merge_climate_data():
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
    unified_df = pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()
    unified_df.to_parquet(output_file, index=False)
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