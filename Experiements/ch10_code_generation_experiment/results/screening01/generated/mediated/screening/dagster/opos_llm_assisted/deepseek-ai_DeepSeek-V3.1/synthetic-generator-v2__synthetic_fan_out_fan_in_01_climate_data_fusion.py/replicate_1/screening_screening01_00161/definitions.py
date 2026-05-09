from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import requests
    import csv
    
    url = "https://bom.gov.au/observations/stations.csv"
    response = requests.get(url)
    response.raise_for_status()
    data = response.text
    with open("bom_data.csv", "w", newline='') as f:
        f.write(data)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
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

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import requests
    import csv
    
    response = requests.get("https://jma.go.jp/weather/stations.csv")
    response.raise_for_status()
    data = response.text.splitlines()
    with open("jma_data.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        for row in csv.reader(data):
            writer.writerow(row)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import requests
    import csv
    
    response = requests.get("https://metoffice.gov.uk/data/stations.csv")
    response.raise_for_status()
    data = response.text
    
    with open("metoffice_data.csv", "w", newline="") as f:
        f.write(data)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import ftplib
    import csv
    import os
    
    ftp_host = "noaa.gov"
    ftp_path = "/weather/stations.csv"
    local_filename = "noaa_data.csv"
    
    try:
        with ftplib.FTP(ftp_host) as ftp:
            ftp.login()
            with open(local_filename, 'wb') as local_file:
                ftp.retrbinary(f"RETR {ftp_path}", local_file.write)
    except ftplib.all_errors as e:
        raise Exception(f"FTP download failed: {e}")
    
    if not os.path.exists(local_filename):
        raise Exception("Downloaded file not found")
    
    with open(local_filename, 'r') as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header is None:
            raise Exception("Downloaded file is empty")
    
    print(f"Successfully downloaded {local_filename}")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import pandas as pd
    import os
    
    input_path = os.path.join('.', 'bom_data.csv')
    output_path = os.path.join('.', 'normalized_bom_data.csv')
    
    df = pd.read_csv(input_path)
    df_normalized = df.copy()
    df_normalized.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    import os
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file {input_path} not found")
    
    df = pd.read_csv(input_path)
    required_columns = ['time', 'latitude', 'longitude', 'variable', 'value']
    if not all(col in df.columns for col in required_columns):
        raise ValueError("Input CSV missing required columns")
    
    df_normalized = df[required_columns].copy()
    df_normalized.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
    import pandas as pd
    
    df = pd.read_csv('jma_data.csv')
    normalized_df = df.rename(columns=str.lower).dropna(how='all')
    normalized_df.to_csv('normalized_jma_data.csv', index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import pandas as pd
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    df = pd.read_csv(input_path)
    df.columns = df.columns.str.strip().str.lower()
    df = df.dropna(how='all')
    df.to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import pandas as pd
    
    df = pd.read_csv('noaa_data.csv')
    df_normalized = df.rename(columns={
        'DATE': 'date',
        'TMAX': 'temperature_max',
        'TMIN': 'temperature_min',
        'PRCP': 'precipitation'
    })
    df_normalized['date'] = pd.to_datetime(df_normalized['date'])
    df_normalized.to_csv('normalized_noaa_data.csv', index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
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