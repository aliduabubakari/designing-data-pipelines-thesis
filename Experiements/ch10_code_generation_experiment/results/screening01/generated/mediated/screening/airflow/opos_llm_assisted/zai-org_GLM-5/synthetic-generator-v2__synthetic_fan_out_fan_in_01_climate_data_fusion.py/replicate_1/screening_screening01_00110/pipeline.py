from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

with DAG(dag_id="climate_data_fusion_pipeline", start_date=datetime(2024,1,1), schedule=None, catchup=False) as dag:
    def _fn_download_bom():
        import urllib.request
        
        source_url = "https://bom.gov.au/observations/stations.csv"
        output_path = "bom_data.csv"
        
        request = urllib.request.Request(source_url, headers={'User-Agent': 'Python-Script'})
        with urllib.request.urlopen(request) as response:
            with open(output_path, 'wb') as output_file:
                output_file.write(response.read())
    download_bom = PythonOperator(task_id="download_bom", python_callable=_fn_download_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_ecmwf():
        import urllib.request
        
        source_url = "https://ecmwf.int/data/stations.csv"
        destination_path = "ecmwf_data.csv"
        
        try:
            urllib.request.urlretrieve(source_url, destination_path)
            print(f"Successfully downloaded data to {destination_path}")
        except Exception as e:
            print(f"Failed to download data: {e}")
    download_ecmwf = PythonOperator(task_id="download_ecmwf", python_callable=_fn_download_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_jma():
        import urllib.request
        
        url = "https://jma.go.jp/weather/stations.csv"
        output_path = "jma_data.csv"
        
        with urllib.request.urlopen(url) as response:
            content = response.read()
            with open(output_path, "wb") as f:
                f.write(content)
    download_jma = PythonOperator(task_id="download_jma", python_callable=_fn_download_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_metoffice():
        import urllib.request
        urllib.request.urlretrieve("https://metoffice.gov.uk/data/stations.csv", "metoffice_data.csv")
    download_metoffice = PythonOperator(task_id="download_metoffice", python_callable=_fn_download_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_download_noaa():
        import urllib.request
        
        source_url = "ftp://noaa.gov/weather/stations.csv"
        output_path = "noaa_data.csv"
        
        with urllib.request.urlopen(source_url, timeout=30) as response:
            content = response.read()
        
        with open(output_path, "wb") as file:
            file.write(content)
    download_noaa = PythonOperator(task_id="download_noaa", python_callable=_fn_download_noaa, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_bom():
        import pandas as pd
        
        # Read raw BOM data
        df = pd.read_csv('bom_data.csv')
        
        # Normalize column names to lowercase with underscores
        df.columns = df.columns.str.lower().str.strip().str.replace(r'\s+', '_', regex=True)
        
        # Normalize string columns: strip whitespace and convert to lowercase
        for col in df.select_dtypes(include=['object']).columns:
            df[col] = df[col].astype(str).str.strip().str.lower()
        
        # Remove any duplicate rows
        df = df.drop_duplicates()
        
        # Write normalized output
        df.to_csv('normalized_bom_data.csv', index=False)
    normalize_bom = PythonOperator(task_id="normalize_bom", python_callable=_fn_normalize_bom, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_ecmwf():
        import pandas as pd
        
        df = pd.read_csv('ecmwf_data.csv')
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        df.to_csv('normalized_ecmwf_data.csv', index=False)
    normalize_ecmwf = PythonOperator(task_id="normalize_ecmwf", python_callable=_fn_normalize_ecmwf, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_jma():
        import pandas as pd
        
        df = pd.read_csv('jma_data.csv')
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        df.to_csv('normalized_jma_data.csv', index=False)
    normalize_jma = PythonOperator(task_id="normalize_jma", python_callable=_fn_normalize_jma, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_metoffice():
        import pandas as pd
        
        df = pd.read_csv('metoffice_data.csv')
        df.columns = df.columns.str.strip().str.lower().str.replace(' ', '_')
        df.to_csv('normalized_metoffice_data.csv', index=False)
    normalize_metoffice = PythonOperator(task_id="normalize_metoffice", python_callable=_fn_normalize_metoffice, retries=2, retry_delay=timedelta(seconds=300))
    def _fn_normalize_noaa():
        import pandas as pd
        
        input_path = 'noaa_data.csv'
        output_path = 'normalized_noaa_data.csv'
        
        df = pd.read_csv(input_path)
        
        # Standardize column names to lowercase with underscores
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        
        # Map common NOAA columns to shared climate schema
        column_mapping = {
            'station': 'station_id',
            'name': 'station_name',
            'date': 'observation_date',
            'prcp': 'precipitation_mm',
            'tmax': 'temp_max_c',
            'tmin': 'temp_min_c',
            'tavg': 'temp_avg_c'
        }
        df.rename(columns={k: v for k, v in column_mapping.items() if k in df.columns}, inplace=True)
        
        # Normalize date format to ISO 8601
        if 'observation_date' in df.columns:
            df['observation_date'] = pd.to_datetime(df['observation_date'], errors='coerce').dt.strftime('%Y-%m-%d')
        
        # Ensure numeric measurement columns
        numeric_cols = ['precipitation_mm', 'temp_max_c', 'temp_min_c', 'temp_avg_c']
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        # Drop rows with missing critical identifiers
        df.dropna(subset=['station_id', 'observation_date'], inplace=True)
        
        df.to_csv(output_path, index=False)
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
        
        dataframes = [pd.read_csv(file_path) for file_path in input_files]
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
