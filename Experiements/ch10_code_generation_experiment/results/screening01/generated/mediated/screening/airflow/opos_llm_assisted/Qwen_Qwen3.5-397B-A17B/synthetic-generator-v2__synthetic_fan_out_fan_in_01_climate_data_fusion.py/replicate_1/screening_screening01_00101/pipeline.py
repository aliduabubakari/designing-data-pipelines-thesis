from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import urllib.request
        source_url = "https://bom.gov.au/observations/stations.csv"
        destination_path = "bom_data.csv"
        with urllib.request.urlopen(source_url, timeout=30) as response, open(destination_path, "wb") as out_file:
            out_file.write(response.read())
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import urllib.request
        
        source_url = "https://ecmwf.int/data/stations.csv"
        output_path = "ecmwf_data.csv"
        
        with urllib.request.urlopen(source_url, timeout=60) as response:
            data = response.read()
        
        with open(output_path, "wb") as file_handle:
            file_handle.write(data)
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import urllib.request
        import os
        
        source_url = "https://jma.go.jp/weather/stations.csv"
        destination_path = "jma_data.csv"
        
        urllib.request.urlretrieve(source_url, destination_path)
        
        if not os.path.isfile(destination_path):
            raise FileNotFoundError(f"Expected output file {destination_path} not found")
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import urllib.request
        import shutil
        
        url = "https://metoffice.gov.uk/data/stations.csv"
        output_path = "metoffice_data.csv"
        
        with urllib.request.urlopen(url, timeout=60) as response:
            with open(output_path, 'wb') as f:
                shutil.copyfileobj(response, f)
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import ftplib
        import urllib.parse
        
        source_url = "ftp://noaa.gov/weather/stations.csv"
        destination_path = "noaa_data.csv"
        
        parsed_url = urllib.parse.urlparse(source_url)
        host = parsed_url.hostname
        remote_path = parsed_url.path
        
        ftp = ftplib.FTP(host, timeout=30)
        try:
            ftp.login()
            with open(destination_path, "wb") as local_file:
                ftp.retrbinary(f"RETR {remote_path}", local_file.write)
        finally:
            ftp.quit()
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import pandas as pd
        input_path = "bom_data.csv"
        output_path = "normalized_bom_data.csv"
        df = pd.read_csv(input_path)
        df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
        df = df.apply(lambda col: col.str.strip() if col.dtype == "object" else col)
        df.fillna("", inplace=True)
        df.to_csv(output_path, index=False)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import pandas as pd
        input_path = "ecmwf_data.csv"
        output_path = "normalized_ecmwf_data.csv"
        df = pd.read_csv(input_path, encoding="utf-8")
        df.columns = df.columns.str.strip().str.lower()
        column_map = {"2t": "temperature", "10u": "wind_u", "10v": "wind_v", "sp": "pressure", "tp": "precipitation", "datetime": "timestamp", "date": "timestamp", "latitude": "latitude", "longitude": "longitude"}
        df.rename(columns={k: v for k, v in column_map.items() if k in df.columns}, inplace=True)
        df.to_csv(output_path, index=False, encoding="utf-8")
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import pandas as pd
        input_path = "jma_data.csv"
        output_path = "normalized_jma_data.csv"
        df = pd.read_csv(input_path)
        df.columns = [str(c).strip().lower() for c in df.columns]
        column_map = {"date": "timestamp", "datetime": "timestamp", "temp": "temperature", "precip": "precipitation"}
        df = df.rename(columns={k: v for k, v in column_map.items() if k in df.columns})
        if "timestamp" in df.columns:
            df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
        df.to_csv(output_path, index=False)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import csv
        input_path = "metoffice_data.csv"
        output_path = "normalized_metoffice_data.csv"
        with open(input_path, "r", newline="", encoding="utf-8") as infile:
            reader = csv.DictReader(infile)
            headers = reader.fieldnames or []
            normalized_fields = [field.strip().lower() for field in headers]
            with open(output_path, "w", newline="", encoding="utf-8") as outfile:
                writer = csv.DictWriter(outfile, fieldnames=normalized_fields)
                writer.writeheader()
                for row in reader:
                    normalized_row = {k.strip().lower(): v.strip() if isinstance(v, str) else v for k, v in row.items()}
                    writer.writerow(normalized_row)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import csv
        
        input_path = "noaa_data.csv"
        output_path = "normalized_noaa_data.csv"
        
        schema_map = {
            "DATE": "timestamp",
            "STATION": "station_id",
            "TMAX": "temperature_max",
            "TMIN": "temperature_min",
            "PRCP": "precipitation"
        }
        output_headers = list(schema_map.values())
        
        with open(input_path, "r", encoding="utf-8", newline="") as infile:
            reader = csv.DictReader(infile)
            with open(output_path, "w", encoding="utf-8", newline="") as outfile:
                writer = csv.DictWriter(outfile, fieldnames=output_headers)
                writer.writeheader()
                for row in reader:
                    clean_row = {k.strip().upper(): v for k, v in row.items()}
                    normalized = {}
                    for raw_key, target_key in schema_map.items():
                        val = clean_row.get(raw_key, "")
                        if isinstance(val, str):
                            val = val.strip()
                        if target_key not in ["timestamp", "station_id"] and val:
                            try:
                                val = float(val)
                            except ValueError:
                                val = None
                        if val == "":
                            val = None
                        normalized[target_key] = val
                    writer.writerow(normalized)
    normalize_noaa = PythonOperator(task_id="normalize_noaa", python_callable=_fn_normalize_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_merge_climate_data():
        import pandas as pd
        source_files = [normalized_noaa_file, normalized_ecmwf_file, normalized_jma_file, normalized_metoffice_file, normalized_bom_file]
        dataframes = [pd.read_csv(file_path) for file_path in source_files]
        unified_dataframe = pd.concat(dataframes, ignore_index=True)
        unified_dataframe.to_parquet(unified_climate_dataset, index=False)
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
