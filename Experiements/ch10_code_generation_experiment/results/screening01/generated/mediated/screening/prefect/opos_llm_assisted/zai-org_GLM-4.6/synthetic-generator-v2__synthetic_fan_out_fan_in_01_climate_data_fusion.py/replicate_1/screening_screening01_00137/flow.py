from prefect import flow, task

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@task(retries=2, retry_delay_seconds=300)
def download_bom():
    import requests
    import pathlib
    response = requests.get("https://bom.gov.au/observations/stations.csv", timeout=30)
    response.raise_for_status()
    output_path = pathlib.Path("bom_data.csv")
    output_path.write_bytes(response.content)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_ecmwf():
    import requests
    import pathlib
    import sys
    
    output_path = pathlib.Path("ecmwf_data.csv")
    source_url = "https://ecmwf.int/data/stations.csv"
    
    try:
        response = requests.get(source_url, timeout=60)
        response.raise_for_status()
        output_path.write_bytes(response.content)
        print(f"Successfully downloaded data to {output_path}", file=sys.stdout)
    except requests.exceptions.RequestException as e:
        print(f"Error downloading data: {e}", file=sys.stderr)
        sys.exit(1)
    except IOError as e:
        print(f"Error writing file: {e}", file=sys.stderr)
        sys.exit(1)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_jma():
    import requests
    import os
    response = requests.get("https://jma.go.jp/weather/stations.csv", timeout=30)
    response.raise_for_status()
    with open("jma_data.csv", "w", encoding="utf-8") as f:
        f.write(response.text)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_metoffice():
    import requests
    import pathlib
    
    source_url = "https://metoffice.gov.uk/data/stations.csv"
    output_path = pathlib.Path("metoffice_data.csv")
    
    response = requests.get(source_url, timeout=30)
    response.raise_for_status()
    
    output_path.write_bytes(response.content)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def download_noaa():
    import urllib.request
    import os
    source_url = "ftp://noaa.gov/weather/stations.csv"
    target_path = "noaa_data.csv"
    urllib.request.urlretrieve(source_url, target_path)
    print(f"Downloaded {source_url} to {target_path}")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_bom():
    import pandas as pd
    import os
    
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    
    if os.path.exists(input_path):
        df = pd.read_csv(input_path)
        df.columns = [c.strip().lower().replace(' ', '_') for c in df.columns]
        df.to_csv(output_path, index=False)
    else:
        pd.DataFrame().to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_ecmwf():
    import pandas as pd
    import os
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    if os.path.exists(input_path):
        try:
            df = pd.read_csv(input_path)
            df.columns = [c.strip().lower().replace(' ', '_') for c in df.columns]
            df['source'] = 'ecmwf'
            df.to_csv(output_path, index=False)
        except Exception as e:
            print(f"Error processing file: {e}")
            raise
    else:
        print(f"Input file not found: {input_path}")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_jma():
    import pandas as pd
    import os
    
    input_path = "jma_data.csv"
    output_path = "normalized_jma_data.csv"
    
    if os.path.exists(input_path):
        df = pd.read_csv(input_path)
        df.columns = [c.strip().lower().replace(' ', '_') for c in df.columns]
        df.to_csv(output_path, index=False)
    else:
        pd.DataFrame().to_csv(output_path, index=False)
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_metoffice():
    import pandas as pd
    import os
    
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    if os.path.exists(input_path):
        try:
            df = pd.read_csv(input_path)
            required_columns = ['date', 'temperature', 'precipitation', 'location']
            if all(col in df.columns for col in required_columns):
                df['date'] = pd.to_datetime(df['date'], errors='coerce').dt.strftime('%Y-%m-%d')
                df['temperature'] = pd.to_numeric(df['temperature'], errors='coerce')
                df['precipitation'] = pd.to_numeric(df['precipitation'], errors='coerce')
                df['location'] = df['location'].astype(str)
                df = df[required_columns]
                df.to_csv(output_path, index=False)
            else:
                missing_cols = [col for col in required_columns if col not in df.columns]
                print(f"Input file missing required columns: {missing_cols}")
        except Exception as e:
            print(f"Failed to process file: {e}")
    else:
        print(f"Input file not found: {input_path}")
    return python_task

@task(retries=2, retry_delay_seconds=300)
def normalize_noaa():
    import pandas as pd
    import os
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    if os.path.exists(input_path):
        try:
            df = pd.read_csv(input_path)
            df.columns = [c.strip().lower().replace(' ', '_') for c in df.columns]
            df['source'] = 'noaa'
            df.to_csv(output_path, index=False)
        except Exception as e:
            print(f"Error processing file: {e}")
    else:
        print(f"Input file not found: {input_path}")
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
    dataframes = []
    for file in input_files:
        if os.path.exists(file):
            df = pd.read_csv(file)
            dataframes.append(df)
    if dataframes:
        unified_df = pd.concat(dataframes, ignore_index=True)
        unified_df.to_parquet("unified_climate_dataset.parquet", index=False)
    else:
        pd.DataFrame().to_parquet("unified_climate_dataset.parquet", index=False)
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