from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import urllib.request
    url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req) as response, open(output_path, "wb") as f:
        f.write(response.read())
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import urllib.request
    source_url = "https://ecmwf.int/data/stations.csv"
    destination_path = "ecmwf_data.csv"
    with urllib.request.urlopen(source_url, timeout=60) as response:
        data = response.read()
        with open(destination_path, "wb") as output_file:
            output_file.write(data)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import urllib.request
    
    source_url = "https://jma.go.jp/weather/stations.csv"
    dest_path = "jma_data.csv"
    
    with urllib.request.urlopen(source_url, timeout=60) as response:
        content = response.read()
    
    with open(dest_path, "wb") as output_file:
        output_file.write(content)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import urllib.request
    source_url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = "metoffice_data.csv"
    urllib.request.urlretrieve(source_url, output_path)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import ftplib
    from urllib.parse import urlparse
    
    ftp_url = "ftp://noaa.gov/weather/stations.csv"
    output_path = "noaa_data.csv"
    
    parsed_url = urlparse(ftp_url)
    ftp_host = parsed_url.hostname
    remote_path = parsed_url.path
    
    ftp_conn = None
    try:
        ftp_conn = ftplib.FTP(ftp_host)
        ftp_conn.login()
        with open(output_path, "wb") as local_file:
            ftp_conn.retrbinary(f"RETR {remote_path}", local_file.write)
    finally:
        if ftp_conn:
            try:
                ftp_conn.quit()
            except Exception:
                ftp_conn.close()
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import csv
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    with open(input_path, "r", encoding="utf-8", newline="") as infile, open(output_path, "w", encoding="utf-8", newline="") as outfile:
        reader = csv.DictReader(infile)
        if reader.fieldnames:
            fieldnames = [str(f).lower().strip() for f in reader.fieldnames]
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                normalized_row = {str(k).lower().strip(): v for k, v in row.items()}
                writer.writerow(normalized_row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    df = pd.read_csv(input_path, encoding="utf-8")
    schema_mapping = {"t2m": "temperature", "sp": "pressure", "latitude": "lat", "longitude": "lon"}
    df = df.rename(columns={k: v for k, v in schema_mapping.items() if k in df.columns})
    df.to_csv(output_path, index=False, encoding="utf-8")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import csv
    input_file = "jma_data.csv"
    output_file = "normalized_jma_data.csv"
    with open(input_file, "r", newline="", encoding="utf-8") as f_in, open(output_file, "w", newline="", encoding="utf-8") as f_out:
        reader = csv.DictReader(f_in)
        normalized_fields = [f.strip().lower() for f in reader.fieldnames] if reader.fieldnames else []
        writer = csv.DictWriter(f_out, fieldnames=normalized_fields)
        writer.writeheader()
        for row in reader:
            writer.writerow({k.strip().lower(): v for k, v in row.items()})
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import csv
    import os
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    if not os.path.isfile(input_path):
        raise FileNotFoundError(f"Input file missing: {input_path}")
    
    rows = []
    headers = []
    
    with open(input_path, "r", encoding="utf-8", newline="") as src:
        reader = csv.DictReader(src)
        if reader.fieldnames:
            headers = [str(h).strip().lower().replace(" ", "_") for h in reader.fieldnames]
        for row in reader:
            normalized = {str(k).strip().lower().replace(" ", "_"): str(v).strip() if v is not None else "" for k, v in row.items()}
            rows.append(normalized)
    
    with open(output_path, "w", encoding="utf-8", newline="") as dst:
        writer = csv.DictWriter(dst, fieldnames=headers)
        writer.writeheader()
        writer.writerows(rows)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import csv
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    schema_map = {"DATE": "date", "TMAX": "max_temp_c", "TMIN": "min_temp_c", "PRCP": "precip_mm"}
    output_fields = ["date", "max_temp_c", "min_temp_c", "precip_mm"]
    with open(input_path, "r", newline="", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        with open(output_path, "w", newline="", encoding="utf-8") as outfile:
            writer = csv.DictWriter(outfile, fieldnames=output_fields)
            writer.writeheader()
            for row in reader:
                normalized = {}
                for src, dst in schema_map.items():
                    value = row.get(src, "")
                    if src in ["TMAX", "TMIN", "PRCP"] and value:
                        try:
                            value = float(value) / 10.0
                        except ValueError:
                            value = ""
                    normalized[dst] = value
                writer.writerow(normalized)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
    import pandas as pd
    input_paths = [normalized_noaa_file, normalized_ecmwf_file, normalized_jma_file, normalized_metoffice_file, normalized_bom_file]
    dataframes = [pd.read_csv(path) for path in input_paths]
    unified_dataframe = pd.concat(dataframes, ignore_index=True)
    unified_dataframe.to_parquet(unified_climate_dataset, index=False)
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