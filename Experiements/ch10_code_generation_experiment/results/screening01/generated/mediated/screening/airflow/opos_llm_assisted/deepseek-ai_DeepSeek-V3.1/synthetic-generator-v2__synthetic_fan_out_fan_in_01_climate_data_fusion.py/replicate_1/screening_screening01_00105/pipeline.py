from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import requests
        import csv
        
        url = "https://bom.gov.au/observations/stations.csv"
        response = requests.get(url)
        response.raise_for_status()
        data = response.text
        with open("bom_data.csv", "w", newline="") as f:
            f.write(data)
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import requests
        import csv
        
        url = "https://ecmwf.int/data/stations.csv"
        response = requests.get(url)
        response.raise_for_status()
        data = response.text
        
        with open("ecmwf_data.csv", "w", newline="") as f:
            f.write(data)
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import requests
        import csv
        
        url = "https://jma.go.jp/weather/stations.csv"
        response = requests.get(url)
        response.raise_for_status()
        data = response.text
        
        with open("jma_data.csv", "w", newline="", encoding="utf-8") as f:
            f.write(data)
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import requests
        import csv
        
        url = "https://metoffice.gov.uk/data/stations.csv"
        response = requests.get(url)
        response.raise_for_status()
        data = response.text
        with open("metoffice_data.csv", "w", newline="") as f:
            f.write(data)
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import ftplib
        import csv
        import os
        
        ftp_host = "noaa.gov"
        ftp_path = "/weather/stations.csv"
        local_filename = "noaa_data.csv"
        
        try:
            with ftplib.FTP(ftp_host) as ftp:
                ftp.login()
                with open(local_filename, 'wb') as f:
                    ftp.retrbinary(f"RETR {ftp_path}", f.write)
        except ftplib.all_errors as e:
            raise Exception(f"FTP error: {e}")
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import pandas as pd
        import os
        
        input_path = os.path.join('.', 'bom_data.csv')
        output_path = os.path.join('.', 'normalized_bom_data.csv')
        
        df = pd.read_csv(input_path)
        df_normalized = df.rename(columns=str.lower).dropna(how='all')
        df_normalized.to_csv(output_path, index=False)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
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
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import pandas as pd
        
        input_path = "jma_data.csv"
        output_path = "normalized_jma_data.csv"
        
        df = pd.read_csv(input_path)
        normalized_df = df.rename(columns=str.lower).dropna(how='all')
        normalized_df.to_csv(output_path, index=False)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import pandas as pd
        
        df = pd.read_csv('metoffice_data.csv')
        df_normalized = df.rename(columns={
            'station_id': 'station_id',
            'date': 'date',
            'tmax': 'max_temperature',
            'tmin': 'min_temperature',
            'rain': 'precipitation'
        })
        df_normalized.to_csv('normalized_metoffice_data.csv', index=False)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import pandas as pd
        
        df = pd.read_csv('noaa_data.csv')
        df['date'] = pd.to_datetime(df['date'])
        df['temperature'] = df['temperature'].astype(float)
        df['station_id'] = df['station_id'].astype(str)
        df.to_csv('normalized_noaa_data.csv', index=False)
    normalize_noaa = PythonOperator(task_id="normalize_noaa", python_callable=_fn_normalize_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_merge_climate_data():
        import pandas as pd
        import os
        
        noaa_df = pd.read_csv('normalized_noaa_data.csv')
        ecmwf_df = pd.read_csv('normalized_ecmwf_data.csv')
        jma_df = pd.read_csv('normalized_jma_data.csv')
        metoffice_df = pd.read_csv('normalized_metoffice_data.csv')
        bom_df = pd.read_csv('normalized_bom_data.csv')
        
        merged_df = pd.concat([noaa_df, ecmwf_df, jma_df, metoffice_df, bom_df], ignore_index=True)
        merged_df.to_parquet('unified_climate_dataset.parquet', index=False)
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
