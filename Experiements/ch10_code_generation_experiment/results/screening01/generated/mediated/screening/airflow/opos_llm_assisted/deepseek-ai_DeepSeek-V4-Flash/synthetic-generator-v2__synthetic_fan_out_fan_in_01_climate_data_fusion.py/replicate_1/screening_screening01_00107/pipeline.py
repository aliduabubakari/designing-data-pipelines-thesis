from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import urllib.request
        import csv
        import io
        
        url = "https://bom.gov.au/observations/stations.csv"
        output_path = "bom_data.csv"
        
        response = urllib.request.urlopen(url, timeout=30)
        content = response.read().decode("utf-8")
        
        reader = csv.reader(io.StringIO(content))
        rows = list(reader)
        
        with open(output_path, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerows(rows)
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import urllib.request
        import csv
        import io
        
        url = "https://ecmwf.int/data/stations.csv"
        response = urllib.request.urlopen(url, timeout=30)
        content = response.read().decode('utf-8')
        reader = csv.reader(io.StringIO(content))
        rows = list(reader)
        with open("ecmwf_data.csv", "w", newline='') as f:
            writer = csv.writer(f)
            writer.writerows(rows)
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import urllib.request
        import csv
        import io
        
        response = urllib.request.urlopen('https://jma.go.jp/weather/stations.csv', timeout=30)
        content = response.read().decode('utf-8')
        reader = csv.reader(io.StringIO(content))
        rows = list(reader)
        with open('jma_data.csv', 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerows(rows)
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import urllib.request
        import csv
        import io
        
        response = urllib.request.urlopen('https://metoffice.gov.uk/data/stations.csv', timeout=30)
        content = response.read().decode('utf-8')
        reader = csv.reader(io.StringIO(content))
        rows = list(reader)
        with open('metoffice_data.csv', 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerows(rows)
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import urllib.request
        import csv
        import io
        
        response = urllib.request.urlopen('ftp://noaa.gov/weather/stations.csv')
        content = response.read().decode('utf-8')
        reader = csv.reader(io.StringIO(content))
        rows = list(reader)
        
        with open('noaa_data.csv', 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerows(rows)
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import csv
        import os
        
        input_path = "bom_data.csv"
        output_path = "normalized_bom_data.csv"
        
        with open(input_path, 'r') as infile, open(output_path, 'w', newline='') as outfile:
            reader = csv.DictReader(infile)
            fieldnames = reader.fieldnames
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                writer.writerow(row)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import csv
        import os
        
        input_path = "ecmwf_data.csv"
        output_path = "normalized_ecmwf_data.csv"
        
        with open(input_path, 'r') as infile, open(output_path, 'w', newline='') as outfile:
            reader = csv.DictReader(infile)
            fieldnames = ['timestamp', 'latitude', 'longitude', 'temperature', 'humidity', 'pressure', 'wind_speed', 'wind_direction']
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                writer.writerow({
                    'timestamp': row.get('time', ''),
                    'latitude': row.get('lat', ''),
                    'longitude': row.get('lon', ''),
                    'temperature': row.get('t2m', ''),
                    'humidity': row.get('rh', ''),
                    'pressure': row.get('sp', ''),
                    'wind_speed': row.get('ws', ''),
                    'wind_direction': row.get('wd', '')
                })
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import csv
        import os
        
        input_path = "jma_data.csv"
        output_path = "normalized_jma_data.csv"
        
        with open(input_path, 'r', newline='') as infile, open(output_path, 'w', newline='') as outfile:
            reader = csv.DictReader(infile)
            fieldnames = reader.fieldnames
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                writer.writerow(row)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import csv
        import os
        
        input_path = "metoffice_data.csv"
        output_path = "normalized_metoffice_data.csv"
        
        with open(input_path, 'r') as infile, open(output_path, 'w', newline='') as outfile:
            reader = csv.DictReader(infile)
            fieldnames = ['date', 'station', 'temperature_c', 'precipitation_mm', 'wind_speed_kmh']
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                writer.writerow({
                    'date': row.get('date', ''),
                    'station': row.get('station', ''),
                    'temperature_c': row.get('temperature_c', ''),
                    'precipitation_mm': row.get('precipitation_mm', ''),
                    'wind_speed_kmh': row.get('wind_speed_kmh', '')
                })
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import csv
        import os
        
        input_path = "noaa_data.csv"
        output_path = "normalized_noaa_data.csv"
        
        with open(input_path, 'r', newline='') as infile, \
             open(output_path, 'w', newline='') as outfile:
            reader = csv.DictReader(infile)
            if not reader.fieldnames:
                raise ValueError("Empty or invalid CSV")
            writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
            writer.writeheader()
            for row in reader:
                cleaned = {k.strip(): v.strip() if v else '' for k, v in row.items()}
                writer.writerow(cleaned)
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
        
        dfs = []
        for f in input_files:
            if os.path.exists(f):
                dfs.append(pd.read_csv(f))
        
        if dfs:
            unified = pd.concat(dfs, ignore_index=True)
            unified.to_parquet("unified_climate_dataset.parquet", index=False)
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
