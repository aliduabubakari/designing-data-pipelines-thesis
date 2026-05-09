from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import urllib.request
        import shutil
        import os
        
        url = "https://bom.gov.au/observations/stations.csv"
        output_path = "bom_data.csv"
        os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
        with urllib.request.urlopen(url) as response, open(output_path, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import urllib.request
        import shutil
        import os
        
        url = "https://ecmwf.int/data/stations.csv"
        output_path = "ecmwf_data.csv"
        os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
        with urllib.request.urlopen(url) as response, open(output_path, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import urllib.request
        import shutil
        import os
        
        url = "https://jma.go.jp/weather/stations.csv"
        output_path = "jma_data.csv"
        os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
        with urllib.request.urlopen(url) as response, open(output_path, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import urllib.request
        import shutil
        import os
        
        url = "https://metoffice.gov.uk/data/stations.csv"
        output_path = "metoffice_data.csv"
        temp_path = output_path + ".tmp"
        
        try:
            with urllib.request.urlopen(url) as response, open(temp_path, 'wb') as out_file:
                shutil.copyfileobj(response, out_file)
            os.replace(temp_path, output_path)
        except Exception:
            if os.path.exists(temp_path):
                os.remove(temp_path)
            raise
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import urllib.request
        import shutil
        import os
        
        url = "ftp://noaa.gov/weather/stations.csv"
        output_path = "noaa_data.csv"
        
        with urllib.request.urlopen(url) as response, open(output_path, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import csv
        import os
        
        input_path = os.path.join(".", "bom_data.csv")
        output_path = os.path.join(".", "normalized_bom_data.csv")
        
        with open(input_path, "r", newline="") as infile:
            reader = csv.DictReader(infile)
            rows = list(reader)
        
        with open(output_path, "w", newline="") as outfile:
            writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
            writer.writeheader()
            writer.writerows(rows)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import pandas as pd
        df = pd.read_csv("ecmwf_data.csv")
        df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
        df.to_csv("normalized_ecmwf_data.csv", index=False)
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import csv
        import os
        
        input_path = os.path.join(".", "jma_data.csv")
        output_path = os.path.join(".", "normalized_jma_data.csv")
        
        with open(input_path, "r", newline="", encoding="utf-8") as infile, \
             open(output_path, "w", newline="", encoding="utf-8") as outfile:
            reader = csv.DictReader(infile)
            if not reader.fieldnames:
                raise ValueError("Input CSV has no headers")
            writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
            writer.writeheader()
            for row in reader:
                writer.writerow(row)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import pandas as pd
        df = pd.read_csv("metoffice_data.csv")
        df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
        df.to_csv("normalized_metoffice_data.csv", index=False)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import pandas as pd
        df = pd.read_csv("noaa_data.csv")
        df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
        df.to_csv("normalized_noaa_data.csv", index=False)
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
        
        dfs = []
        for f in input_files:
            if os.path.exists(f):
                dfs.append(pd.read_csv(f))
        
        if dfs:
            merged = pd.concat(dfs, ignore_index=True)
            merged.to_parquet(output_file, index=False)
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
