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
        
        url = "https://ecmwf.int/data/stations.csv"
        output_path = "ecmwf_data.csv"
        
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        with open(output_path, "wb") as f:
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
        import os
        
        source_url = "ftp://noaa.gov/weather/stations.csv"
        destination_path = "noaa_data.csv"
        
        try:
            urllib.request.urlretrieve(source_url, destination_path)
            status = "success"
        except Exception as e:
            status = f"failed: {str(e)}"
        
        output_metadata = {
            "file_path": destination_path,
            "status": status
        }
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import pandas as pd
        
        input_path = 'bom_data.csv'
        output_path = 'normalized_bom_data.csv'
        
        df = pd.read_csv(input_path)
        
        # Define the shared climate schema mapping
        # This is a placeholder for the actual normalization logic
        schema_mapping = {
            'raw_part_number': 'part_id',
            'raw_description': 'description',
            'raw_quantity': 'quantity',
            'raw_unit': 'uom'
        }
        
        # Normalize columns by renaming and ensuring standard types
        df_normalized = df.rename(columns=schema_mapping)
        df_normalized = df_normalized[[col for col in schema_mapping.values() if col in df_normalized.columns]]
        
        df_normalized.to_csv(output_path, index=False)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import pandas as pd
        import os
        
        input_path = 'ecmwf_data.csv'
        output_path = 'normalized_ecmwf_data.csv'
        
        if os.path.exists(input_path):
            df = pd.read_csv(input_path)
            # Placeholder for normalization logic to match shared climate schema
            normalized_df = df.copy()
            normalized_df.to_csv(output_path, index=False)
        else:
            raise FileNotFoundError(f"Input file {input_path} not found.")
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import pandas as pd
        input_path = 'jma_data.csv'
        output_path = 'normalized_jma_data.csv'
        df = pd.read_csv(input_path)
        # Placeholder for normalization logic: mapping JMA columns to shared climate schema
        # Example: df = df.rename(columns={'jma_temp': 'temperature', 'jma_precip': 'precipitation'})
        df_normalized = df.copy()
        df_normalized.to_csv(output_path, index=False)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import pandas as pd
        
        input_path = 'metoffice_data.csv'
        output_path = 'normalized_metoffice_data.csv'
        
        df = pd.read_csv(input_path)
        
        # Placeholder for normalization logic to match shared climate schema
        # In a real scenario, this would involve renaming columns, casting types, and reordering
        df_normalized = df.copy()
        
        df_normalized.to_csv(output_path, index=False)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import pandas as pd
        
        input_path = 'noaa_data.csv'
        output_path = 'normalized_noaa_data.csv'
        
        df = pd.read_csv(input_path)
        
        # Define the shared climate schema mapping
        # This is a placeholder for the actual normalization logic
        schema_mapping = {
            'raw_temp': 'temperature',
            'raw_date': 'timestamp',
            'raw_station': 'station_id'
        }
        
        normalized_df = df.rename(columns=schema_mapping)
        
        # Ensure required columns exist or handle missing data
        required_columns = ['temperature', 'timestamp', 'station_id']
        for col in required_columns:
            if col not in normalized_df.columns:
                normalized_df[col] = None
        
        normalized_df = normalized_df[required_columns]
        
        normalized_df.to_csv(output_path, index=False)
    normalize_noaa = PythonOperator(task_id="normalize_noaa", python_callable=_fn_normalize_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_merge_climate_data():
        import pandas as pd
        
        files = [
            'normalized_noaa_data.csv',
            'normalized_ecmwf_data.csv',
            'normalized_jma_data.csv',
            'normalized_metoffice_data.csv',
            'normalized_bom_data.csv'
        ]
        
        dataframes = [pd.read_csv(f) for f in files]
        unified_df = pd.concat(dataframes, ignore_index=True)
        unified_df.to_parquet('unified_climate_dataset.parquet', index=False)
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
