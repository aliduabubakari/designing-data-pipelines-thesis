from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import urllib.request
        import os
        
        # Ensure deterministic output path
        output_path = "bom_data.csv"
        
        # Download CSV data from BOM API
        with urllib.request.urlopen("https://bom.gov.au/observations/stations.csv") as response:
            data = response.read()
        
        # Write data to local file
        with open(output_path, "wb") as f:
            f.write(data)
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import urllib.request
        import os
        
        # Ensure deterministic output path
        output_path = "ecmwf_data.csv"
        
        # Download CSV data from ECMWF API
        urllib.request.urlretrieve("https://ecmwf.int/data/stations.csv", output_path)
        
        # Ensure file exists and is non-empty (light validation)
        assert os.path.isfile(output_path) and os.path.getsize(output_path) > 0, "Downloaded file is missing or empty"
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import urllib.request
        import os
        
        # Ensure deterministic, side-effect-light behavior
        input_url = "https://jma.go.jp/weather/stations.csv"
        output_path = "jma_data.csv"
        
        # Download CSV data from JMA API
        with urllib.request.urlopen(input_url) as response:
            data = response.read()
        
        # Write data to local file
        with open(output_path, 'wb') as f:
            f.write(data)
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import urllib.request
        import os
        
        # Ensure deterministic output path
        output_path = "metoffice_data.csv"
        source_url = "https://metoffice.gov.uk/data/stations.csv"
        
        # Download CSV data
        with urllib.request.urlopen(source_url) as response:
            data = response.read()
        
        # Write to local file
        with open(output_path, "wb") as f:
            f.write(data)
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import urllib.request
        import os
        
        # Ensure deterministic output path
        output_path = "noaa_data.csv"
        
        # Download NOAA station data from FTP
        urllib.request.urlretrieve("ftp://noaa.gov/weather/stations.csv", output_path)
        
        # Verify file was written
        assert os.path.isfile(output_path) and os.path.getsize(output_path) > 0
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import csv
        import os
        
        input_path = "bom_data.csv"
        output_path = "normalized_bom_data.csv"
        
        with open(input_path, mode='r', newline='', encoding='utf-8') as infile, \
             open(output_path, mode='w', newline='', encoding='utf-8') as outfile:
            reader = csv.DictReader(infile)
            fieldnames = ['timestamp', 'temperature', 'humidity', 'location']
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                normalized_row = {
                    'timestamp': row.get('observation_time', '').strip(),
                    'temperature': row.get('temp', '').strip(),
                    'humidity': row.get('humidity', '').strip(),
                    'location': row.get('station', '').strip()
                }
                writer.writerow(normalized_row)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import pandas as pd
        
        # Load raw ECMWF data
        df = pd.read_csv("ecmwf_data.csv")
        
        # Ensure deterministic output by sorting if applicable (e.g., by timestamp or index)
        if 'time' in df.columns:
            df = df.sort_values('time').reset_index(drop=True)
        
        # Minimal normalization: ensure consistent column naming and types
        # Assuming shared climate schema expects: time, latitude, longitude, temperature, precipitation
        # Adjust column names as needed based on actual raw schema (placeholder mapping)
        column_mapping = {
            't2m': 'temperature',      # example: 2m temperature
            'tp': 'precipitation',     # example: total precipitation
            'lat': 'latitude',
            'lon': 'longitude',
            'time': 'time'
        }
        df = df.rename(columns=column_mapping)
        
        # Select only required columns (adjust based on actual shared schema)
        required_columns = ['time', 'latitude', 'longitude', 'temperature', 'precipitation']
        df = df[required_columns]
        
        # Save normalized data
        df.to_csv("normalized_ecmwf_data.csv", index=False)
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import csv
        import os
        
        input_path = "jma_data.csv"
        output_path = "normalized_jma_data.csv"
        
        with open(input_path, mode='r', newline='', encoding='utf-8') as infile, \
             open(output_path, mode='w', newline='', encoding='utf-8') as outfile:
        
            reader = csv.DictReader(infile)
            fieldnames = ['timestamp', 'temperature_celsius', 'humidity_percent', 'wind_speed_kmh']
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
        
            for row in reader:
                normalized_row = {
                    'timestamp': row.get('datetime', '').strip(),
                    'temperature_celsius': row.get('temp', '').strip(),
                    'humidity_percent': row.get('humidity', '').strip(),
                    'wind_speed_kmh': row.get('wind', '').strip()
                }
                writer.writerow(normalized_row)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import csv
        import os
        
        input_path = "metoffice_data.csv"
        output_path = "normalized_metoffice_data.csv"
        
        with open(input_path, mode='r', newline='', encoding='utf-8') as infile, \
             open(output_path, mode='w', newline='', encoding='utf-8') as outfile:
            reader = csv.DictReader(infile)
            fieldnames = ['timestamp', 'temperature_celsius', 'humidity_percent', 'wind_speed_kmh']
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                normalized_row = {
                    'timestamp': row.get('timestamp', '').strip(),
                    'temperature_celsius': row.get('temperature', '').strip(),
                    'humidity_percent': row.get('humidity', '').strip(),
                    'wind_speed_kmh': row.get('wind_speed', '').strip()
                }
                writer.writerow(normalized_row)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import csv
        import os
        
        input_path = "noaa_data.csv"
        output_path = "normalized_noaa_data.csv"
        
        with open(input_path, mode='r', newline='', encoding='utf-8') as infile, \
             open(output_path, mode='w', newline='', encoding='utf-8') as outfile:
        
            reader = csv.DictReader(infile)
            fieldnames = ['timestamp', 'location', 'temperature', 'humidity', 'pressure']
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
        
            for row in reader:
                normalized_row = {
                    'timestamp': row.get('date', '').strip(),
                    'location': row.get('station', '').strip(),
                    'temperature': row.get('temp', '').strip(),
                    'humidity': row.get('rh', '').strip(),
                    'pressure': row.get('pressure', '').strip()
                }
                writer.writerow(normalized_row)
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
        
        dataframes = []
        for file in input_files:
            if not os.path.exists(file):
                raise FileNotFoundError(f"Input file {file} not found.")
            df = pd.read_csv(file)
            dataframes.append(df)
        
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
