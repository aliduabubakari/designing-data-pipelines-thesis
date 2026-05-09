from dagster import op, job

SCHEDULE = {'enabled': True, 'cron': None, 'timezone': None, 'catchup': None, 'max_active_runs': None}

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_bom():
    import requests
    import os
    
    source_url = "https://bom.gov.au/observations/stations.csv"
    output_path = "bom_data.csv"
    
    try:
        response = requests.get(source_url, timeout=30)
        response.raise_for_status()
        with open(output_path, "w", encoding="utf-8") as f:
            f.write(response.text)
    except requests.exceptions.RequestException as e:
        print(f"Error downloading data: {e}")
        raise
    except IOError as e:
        print(f"Error writing file: {e}")
        raise
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_ecmwf():
    import requests
    import os
    import sys
    import logging
    
    logging.basicConfig(level=logging.INFO, stream=sys.stdout)
    logger = logging.getLogger(__name__)
    
    SOURCE_URL = "https://ecmwf.int/data/stations.csv"
    OUTPUT_FILE = "ecmwf_data.csv"
    
    try:
        logger.info(f"Requesting data from {SOURCE_URL}")
        response = requests.get(SOURCE_URL, timeout=30)
        response.raise_for_status()
        logger.info("Successfully fetched data from ECMWF API.")
        
        with open(OUTPUT_FILE, 'w', encoding='utf-8') as f:
            f.write(response.text)
        logger.info(f"Successfully wrote data to {OUTPUT_FILE}")
    
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error while fetching data: {e}")
        sys.exit(1)
    except IOError as e:
        logger.error(f"File system error while writing data: {e}")
        sys.exit(1)
    except Exception as e:
        logger.error(f"An unexpected error occurred: {e}")
        sys.exit(1)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_jma():
    import urllib.request
    urllib.request.urlretrieve("https://jma.go.jp/weather/stations.csv", "jma_data.csv")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_metoffice():
    import requests
    import pathlib
    import sys
    
    def download_metoffice_data():
        source_url = "https://metoffice.gov.uk/data/stations.csv"
        output_path = pathlib.Path("metoffice_data.csv")
        
        try:
            response = requests.get(source_url, timeout=30)
            response.raise_for_status()
            output_path.write_bytes(response.content)
            print(f"Successfully downloaded data to {output_path}", file=sys.stderr)
        except requests.RequestException as e:
            print(f"Error downloading data: {e}", file=sys.stderr)
            sys.exit(1)
    
    download_metoffice_data()
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def download_noaa():
    import urllib.request
    import os
    urllib.request.urlretrieve("ftp://noaa.gov/weather/stations.csv", "noaa_data.csv")
    print("Downloaded NOAA data to noaa_data.csv")
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_bom(upstream_0):
    import pandas as pd
    import os
    
    input_path = "bom_data.csv"
    output_path = "normalized_bom_data.csv"
    
    if os.path.exists(input_path):
        df = pd.read_csv(input_path)
        normalized_df = df.copy()
        normalized_df.to_csv(output_path, index=False)
    else:
        pd.DataFrame().to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_ecmwf(upstream_0):
    import pandas as pd
    import os
    
    input_path = "ecmwf_data.csv"
    output_path = "normalized_ecmwf_data.csv"
    
    if os.path.exists(input_path):
        df = pd.read_csv(input_path)
        df.columns = [c.strip().lower().replace(' ', '_') for c in df.columns]
        df.to_csv(output_path, index=False)
    else:
        pd.DataFrame().to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_jma(upstream_0):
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

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_metoffice(upstream_0):
    import pandas as pd
    import os
    
    # Define file paths
    input_path = "metoffice_data.csv"
    output_path = "normalized_metoffice_data.csv"
    
    # Check if input file exists
    if os.path.exists(input_path):
        # Read the raw MetOffice data
        df = pd.read_csv(input_path)
    
        # Define the shared climate schema columns
        shared_schema_columns = [
            "observation_timestamp",
            "station_id",
            "temperature_celsius",
            "humidity_percent",
            "wind_speed_kph",
            "precipitation_mm"
        ]
    
        # Create a new DataFrame for the normalized data
        normalized_df = pd.DataFrame(columns=shared_schema_columns)
    
        # Map MetOffice columns to the shared schema
        # Assuming MetOffice CSV has columns like 'date', 'time', 'station', 'temp', 'humid', 'wind', 'rain'
        # This mapping is hypothetical and would need to be adjusted based on the actual source schema.
        if "date" in df.columns and "time" in df.columns:
            normalized_df["observation_timestamp"] = pd.to_datetime(df["date"] + " " + df["time"])
        if "station" in df.columns:
            normalized_df["station_id"] = df["station"]
        if "temp" in df.columns:
            normalized_df["temperature_celsius"] = df["temp"]
        if "humid" in df.columns:
            normalized_df["humidity_percent"] = df["humid"]
        if "wind" in df.columns:
            normalized_df["wind_speed_kph"] = df["wind"]
        if "rain" in df.columns:
            normalized_df["precipitation_mm"] = df["rain"]
    
        # Save the normalized data to a new CSV file
        normalized_df.to_csv(output_path, index=False)
    else:
        # Create an empty file with headers if input does not exist
        pd.DataFrame(columns=["observation_timestamp", "station_id", "temperature_celsius", "humidity_percent", "wind_speed_kph", "precipitation_mm"]).to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def normalize_noaa(upstream_0):
    import pandas as pd
    import os
    
    input_path = "noaa_data.csv"
    output_path = "normalized_noaa_data.csv"
    
    if os.path.exists(input_path):
        df = pd.read_csv(input_path)
        df.columns = [c.lower().replace(' ', '_') for c in df.columns]
        df.to_csv(output_path, index=False)
    else:
        pd.DataFrame().to_csv(output_path, index=False)
    return python_task

@op(retry_policy={'max_retries': 2, 'delay': 300})
def merge_climate_data(upstream_0, upstream_1, upstream_2, upstream_3, upstream_4):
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
    for file_path in input_files:
        if os.path.exists(file_path):
            df = pd.read_csv(file_path)
            dataframes.append(df)
    if dataframes:
        unified_df = pd.concat(dataframes, ignore_index=True)
        unified_df.to_parquet("unified_climate_dataset.parquet", index=False)
    else:
        pd.DataFrame().to_parquet("unified_climate_dataset.parquet", index=False)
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