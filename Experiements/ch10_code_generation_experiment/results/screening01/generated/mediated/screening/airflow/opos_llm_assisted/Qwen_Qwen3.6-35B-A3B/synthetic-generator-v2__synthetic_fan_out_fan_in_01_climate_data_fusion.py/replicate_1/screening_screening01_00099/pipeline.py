from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import urllib.request
        url = "https://bom.gov.au/observations/stations.csv"
        output_path = "bom_data.csv"
        with urllib.request.urlopen(url) as response, open(output_path, "wb") as out_file:
            out_file.write(response.read())
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import urllib.request
        import shutil
        
        url = "https://ecmwf.int/data/stations.csv"
        output_path = "ecmwf_data.csv"
        
        with urllib.request.urlopen(url) as response:
            response.raise_for_status()
            with open(output_path, "wb") as out_file:
                shutil.copyfileobj(response, out_file)
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import urllib.request
        url = "https://jma.go.jp/weather/stations.csv"
        output_path = "jma_data.csv"
        urllib.request.urlretrieve(url, output_path)
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import urllib.request
        url = "https://metoffice.gov.uk/data/stations.csv"
        output_path = "metoffice_data.csv"
        with urllib.request.urlopen(url, timeout=30) as response:
            data = response.read()
        with open(output_path, "wb") as f:
            f.write(data)
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import urllib.request
        
        source_url = "ftp://noaa.gov/weather/stations.csv"
        dest_path = "noaa_data.csv"
        
        with urllib.request.urlopen(source_url) as response, open(dest_path, "wb") as out_file:
            while True:
                chunk = response.read(8192)
                if not chunk:
                    break
                out_file.write(chunk)
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import pandas as pd
        input_path = "bom_data.csv"
        output_path = "normalized_bom_data.csv"
        df = pd.read_csv(input_path)
        df.columns = [col.strip().lower().replace(" ", "_").replace("-", "_") for col in df.columns]
        df = df.drop_duplicates()
        numeric_cols = df.select_dtypes(include="number").columns
        df[numeric_cols] = df[numeric_cols].fillna(0)
        df = df.sort_index()
        df.to_csv(output_path, index=False)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import pandas as pd
        import numpy as np
        input_path = "ecmwf_data.csv"
        output_path = "normalized_ecmwf_data.csv"
        df = pd.read_csv(input_path)
        df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
        df = df.replace("", np.nan)
        df = df.dropna(how="all")
        df = df.fillna(0)
        df.to_csv(output_path, index=False)
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import pandas as pd
        df = pd.read_csv("jma_data.csv")
        if df.empty:
            df.to_csv("normalized_jma_data.csv", index=False)
        else:
            df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
            for col in df.select_dtypes(include="number").columns:
                df[col] = df[col].fillna(0)
            for col in df.select_dtypes(include="object").columns:
                df[col] = df[col].fillna("")
            sort_key = "date" if "date" in df.columns else df.columns[0]
            df = df.sort_values(by=sort_key).reset_index(drop=True)
            df.to_csv("normalized_jma_data.csv", index=False)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import pandas as pd
        import re
        
        input_path = "metoffice_data.csv"
        output_path = "normalized_metoffice_data.csv"
        
        df = pd.read_csv(input_path)
        df.columns = [re.sub(r'[^a-z0-9]+', '_', col.strip().lower()).strip('_') for col in df.columns]
        df = df.fillna({c: 0 if pd.api.types.is_numeric_dtype(df[c]) else '' for c in df.columns})
        for col in df.columns:
            if any(k in col for k in ['date', 'time']):
                df[col] = pd.to_datetime(df[col], errors='coerce').dt.strftime('%Y-%m-%d')
        df.to_csv(output_path, index=False)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import pandas as pd
        
        input_path = "noaa_data.csv"
        output_path = "normalized_noaa_data.csv"
        
        df = pd.read_csv(input_path)
        
        df.columns = [col.strip().lower().replace(' ', '_').replace('-', '_') for col in df.columns]
        
        for col in df.select_dtypes(include='object').columns:
            df[col] = df[col].fillna('')
        for col in df.select_dtypes(include='number').columns:
            df[col] = df[col].fillna(0)
        
        for col in df.columns:
            if any(kw in col for kw in ['date', 'time', 'year', 'month', 'day']):
                df[col] = pd.to_datetime(df[col], errors='coerce').dt.strftime('%Y-%m-%d')
        
        df = df.dropna(axis=1, how='all')
        
        df.to_csv(output_path, index=False)
    normalize_noaa = PythonOperator(task_id="normalize_noaa", python_callable=_fn_normalize_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_merge_climate_data():
        import pandas as pd
        import os
        
        input_files = [
            "normalized_noaa_data.csv",
            "normalized_ecmwf_data.csv",
            "normalized_jma_data.csv",
            "normalized_metoffice_data.csv",
            "normalized_bom_data.csv"
        ]
        output_file = "unified_climate_dataset.parquet"
        
        dataframes = [pd.read_csv(f) for f in input_files if os.path.isfile(f)]
        unified_df = pd.concat(dataframes, ignore_index=True) if dataframes else pd.DataFrame()
        unified_df.to_parquet(output_file, index=False)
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
