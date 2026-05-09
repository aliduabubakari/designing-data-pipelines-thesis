from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import requests
        import csv
        import os
        
        url = "https://bom.gov.au/observations/stations.csv"
        output_path = "bom_data.csv"
        
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        with open(output_path, 'w', newline='', encoding='utf-8') as f:
            f.write(response.text)
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import urllib.request
        import csv
        
        url = "https://ecmwf.int/data/stations.csv"
        local_path = "ecmwf_data.csv"
        
        response = urllib.request.urlopen(url)
        data = response.read().decode('utf-8')
        with open(local_path, 'w', newline='', encoding='utf-8') as f:
            f.write(data)
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import requests
        import csv
        import os
        
        url = "https://jma.go.jp/weather/stations.csv"
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.text
        output_path = "jma_data.csv"
        with open(output_path, 'w', newline='', encoding='utf-8') as f:
            f.write(data)
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import requests
        import csv
        import os
        
        source_url = "https://metoffice.gov.uk/data/stations.csv"
        output_path = "metoffice_data.csv"
        
        response = requests.get(source_url, timeout=30)
        response.raise_for_status()
        
        with open(output_path, 'w', newline='', encoding='utf-8') as f:
            f.write(response.text)
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import ftplib
        import csv
        import os
        
        ftp_url = "ftp://noaa.gov/weather/stations.csv"
        parsed_url = ftplib.parse_ftp_url(ftp_url)
        host = parsed_url.host
        path = parsed_url.path
        
        ftp = ftplib.FTP(host)
        ftp.login()
        with open('noaa_data.csv', 'wb') as f:
            ftp.retrbinary(f'RETR {path}', f.write)
        ftp.quit()
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import pandas as pd
        import os
        
        input_path = "bom_data.csv"
        output_path = "normalized_bom_data.csv"
        
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Input file not found: {input_path}")
        
        df = pd.read_csv(input_path)
        required_columns = ["station_id", "date", "temperature", "precipitation"]
        for col in required_columns:
            if col not in df.columns:
                raise ValueError(f"Missing required column: {col}")
        
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        if df["date"].isna().any():
            raise ValueError("Invalid date values found")
        
        df["temperature"] = pd.to_numeric(df["temperature"], errors="coerce")
        df["precipitation"] = pd.to_numeric(df["precipitation"], errors="coerce")
        if df[["temperature", "precipitation"]].isna().any().any():
            raise ValueError("Non-numeric values in temperature or precipitation")
        
        df = df[required_columns].copy()
        df.to_csv(output_path, index=False)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import pandas as pd
        import os
        
        input_path = os.path.join('.', 'ecmwf_data.csv')
        output_path = os.path.join('.', 'normalized_ecmwf_data.csv')
        
        df = pd.read_csv(input_path)
        df.columns = df.columns.str.strip().str.lower()
        df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
        df = df.dropna(subset=['timestamp'])
        df = df.sort_values('timestamp').reset_index(drop=True)
        df.to_csv(output_path, index=False)
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import pandas as pd
        import os
        
        input_path = "jma_data.csv"
        output_path = "normalized_jma_data.csv"
        
        df = pd.read_csv(input_path)
        df.columns = df.columns.str.strip().str.lower()
        df['date'] = pd.to_datetime(df['date'], errors='coerce')
        df = df.dropna(subset=['date'])
        df = df.sort_values('date')
        df.to_csv(output_path, index=False)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import pandas as pd
        import os
        
        input_path = "metoffice_data.csv"
        output_path = "normalized_metoffice_data.csv"
        
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Input file not found: {input_path}")
        
        df = pd.read_csv(input_path)
        required_columns = ["station_id", "timestamp", "temperature", "humidity", "pressure"]
        missing_columns = [col for col in required_columns if col not in df.columns]
        if missing_columns:
            raise ValueError(f"Missing required columns: {missing_columns}")
        
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
        if df["timestamp"].isna().any():
            raise ValueError("Invalid timestamp values found")
        
        df_normalized = df[required_columns].copy()
        df_normalized["temperature"] = pd.to_numeric(df_normalized["temperature"], errors="coerce")
        df_normalized["humidity"] = pd.to_numeric(df_normalized["humidity"], errors="coerce")
        df_normalized["pressure"] = pd.to_numeric(df_normalized["pressure"], errors="coerce")
        
        if df_normalized[["temperature", "humidity", "pressure"]].isna().any().any():
            raise ValueError("Non-numeric values found in measurement columns")
        
        df_normalized.to_csv(output_path, index=False)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import pandas as pd
        import os
        
        input_path = "noaa_data.csv"
        output_path = "normalized_noaa_data.csv"
        
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"Input file not found: {input_path}")
        
        df = pd.read_csv(input_path)
        df.columns = df.columns.str.strip().str.lower().str.replace(' ', '_')
        required_columns = ['station', 'date', 'temperature', 'precipitation']
        for col in required_columns:
            if col not in df.columns:
                raise ValueError(f"Missing required column: {col}")
        df['date'] = pd.to_datetime(df['date'], errors='coerce')
        df = df.dropna(subset=['date'])
        df['temperature'] = pd.to_numeric(df['temperature'], errors='coerce')
        df['precipitation'] = pd.to_numeric(df['precipitation'], errors='coerce')
        df = df[['station', 'date', 'temperature', 'precipitation']]
        df.to_csv(output_path, index=False)
    normalize_noaa = PythonOperator(task_id="normalize_noaa", python_callable=_fn_normalize_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_merge_climate_data():
        import pandas as pd
        import os
        
        normalized_noaa_file = "normalized_noaa_data.csv"
        normalized_ecmwf_file = "normalized_ecmwf_data.csv"
        normalized_jma_file = "normalized_jma_data.csv"
        normalized_metoffice_file = "normalized_metoffice_data.csv"
        normalized_bom_file = "normalized_bom_data.csv"
        unified_climate_dataset = "unified_climate_dataset.parquet"
        
        input_files = [
            normalized_noaa_file,
            normalized_ecmwf_file,
            normalized_jma_file,
            normalized_metoffice_file,
            normalized_bom_file
        ]
        
        existing_files = [f for f in input_files if os.path.exists(f)]
        if not existing_files:
            raise FileNotFoundError("No input files found.")
        
        dataframes = []
        for file in existing_files:
            df = pd.read_csv(file)
            dataframes.append(df)
        
        if not dataframes:
            raise ValueError("No data loaded from input files.")
        
        merged_df = pd.concat(dataframes, ignore_index=True)
        merged_df.to_parquet(unified_climate_dataset, index=False)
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
