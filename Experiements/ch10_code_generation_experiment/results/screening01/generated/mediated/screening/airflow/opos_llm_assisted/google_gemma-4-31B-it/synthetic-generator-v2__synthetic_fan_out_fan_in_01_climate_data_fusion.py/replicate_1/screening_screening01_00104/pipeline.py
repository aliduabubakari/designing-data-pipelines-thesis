from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import requests
        
        url = "https://bom.gov.au/observations/stations.csv"
        output_path = "bom_data.csv"
        
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        with open(output_path, "wb") as f:
            f.write(response.content)
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import requests
        
        source_url = "https://ecmwf.int/data/stations.csv"
        destination_path = "ecmwf_data.csv"
        
        response = requests.get(source_url, timeout=30)
        response.raise_for_status()
        
        with open(destination_path, "wb") as f:
            f.write(response.content)
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import requests
        
        url = "https://jma.go.jp/weather/stations.csv"
        output_path = "jma_data.csv"
        
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        with open(output_path, "wb") as f:
            f.write(response.content)
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import requests
        
        url = "https://metoffice.gov.uk/data/stations.csv"
        output_path = "metoffice_data.csv"
        
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        with open(output_path, "wb") as f:
            f.write(response.content)
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import urllib.request
        
        source_url = "ftp://noaa.gov/weather/stations.csv"
        destination_path = "noaa_data.csv"
        
        with urllib.request.urlopen(source_url) as response:
            data = response.read()
            with open(destination_path, "wb") as output_file:
                output_file.write(data)
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import pandas as pd
        
        input_path = 'bom_data.csv'
        output_path = 'normalized_bom_data.csv'
        
        df = pd.read_csv(input_path)
        
        # Define the shared climate schema mapping
        # This is a minimal deterministic transformation based on the task description
        schema_mapping = {
            'source_column_1': 'timestamp',
            'source_column_2': 'location_id',
            'source_column_3': 'temperature',
            'source_column_4': 'humidity'
        }
        
        # Rename columns to match schema if they exist, otherwise keep as is
        df_normalized = df.rename(columns=schema_mapping)
        
        # Ensure only schema-compliant columns are exported
        final_columns = [col for col in schema_mapping.values() if col in df_normalized.columns]
        if final_columns:
            df_normalized = df_normalized[final_columns]
        
        df_normalized.to_csv(output_path, index=False)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import pandas as pd
        
        input_path = "ecmwf_data.csv"
        output_path = "normalized_ecmwf_data.csv"
        
        df = pd.read_csv(input_path)
        
        # Define shared climate schema mapping
        # This is a minimal deterministic transformation based on the task description
        schema_mapping = {
            'temp': 'temperature',
            'precip': 'precipitation',
            'time': 'timestamp',
            'lat': 'latitude',
            'lon': 'longitude'
        }
        
        df_normalized = df.rename(columns=schema_mapping)
        
        # Ensure only schema-compliant columns are kept if they exist
        final_columns = [col for col in schema_mapping.values() if col in df_normalized.columns]
        df_normalized = df_normalized[final_columns]
        
        df_normalized.to_csv(output_path, index=False)
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import pandas as pd
        
        input_path = 'jma_data.csv'
        output_path = 'normalized_jma_data.csv'
        
        df = pd.read_csv(input_path)
        
        # Define shared climate schema mapping
        # This is a minimal deterministic transformation based on the task description
        schema_mapping = {
            'source': 'JMA',
            'normalized_at': pd.Timestamp.now(tz='UTC').isoformat()
        }
        
        # Apply normalization logic
        normalized_df = df.copy()
        for key, value in schema_mapping.items():
            normalized_df[key] = value
        
        normalized_df.to_csv(output_path, index=False)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import pandas as pd
        
        input_path = "metoffice_data.csv"
        output_path = "normalized_metoffice_data.csv"
        
        df = pd.read_csv(input_path)
        
        # Minimal normalization logic to align with a shared climate schema
        # Assuming standard climate columns: timestamp, location, temperature, precipitation
        normalized_df = df.copy()
        
        # Example mapping: rename columns to shared schema if they differ
        column_mapping = {
            'Date': 'timestamp',
            'Station': 'location',
            'Temp_C': 'temperature',
            'Precip_mm': 'precipitation'
        }
        normalized_df = normalized_df.rename(columns=column_mapping)
        
        # Ensure only schema-compliant columns are kept
        schema_columns = ['timestamp', 'location', 'temperature', 'precipitation']
        normalized_df = normalized_df[[col for col in schema_columns if col in normalized_df.columns]]
        
        normalized_df.to_csv(output_path, index=False)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import pandas as pd
        
        input_path = 'noaa_data.csv'
        output_path = 'normalized_noaa_data.csv'
        
        df = pd.read_csv(input_path)
        
        # Minimal normalization: ensure column names are lowercase and stripped
        df.columns = [col.strip().lower() for col in df.columns]
        
        # Example mapping to a shared climate schema (generic implementation)
        # In a real scenario, this would map specific NOAA columns to schema columns
        df_normalized = df.copy()
        
        df_normalized.to_csv(output_path, index=False)
    normalize_noaa = PythonOperator(task_id="normalize_noaa", python_callable=_fn_normalize_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_merge_climate_data():
        import pandas as pd
        
        input_files = [
            "normalized_noaa_data.csv",
            "normalized_ecmwf_data.csv",
            "normalized_jma_data.csv",
            "normalized_metoffice_data.csv",
            "normalized_bom_data.csv"
        ]
        
        dataframes = [pd.read_csv(file) for file in input_files]
        unified_df = pd.concat(dataframes, ignore_index=True)
        unified_df.to_parquet("unified_climate_dataset.parquet", index=False)
    merge_climate_data = PythonOperator(task_id="merge_climate_data", python_callable=_fn_merge_climate_data, retries=2, retry_delay=timedelta(seconds=300))

    download_bom >> normalize_bom
    download_ecmwf >> normalize_ecmwf
    download_jma >> normalize_jma
    download_metoffice >> normalize_metoffice
    download_noaa >> normalize_noaa
    normalize_bom >> merge_climate_data
    normalize_ecmwf >> merge_climate_data
    normalize_jma >> merge_climate_data
    normalize_metoffice >> merge_climate_data
    normalize_noaa >> merge_climate_data
