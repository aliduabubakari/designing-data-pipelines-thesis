import datetime
import os
from pathlib import Path

import pandas as pd
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': datetime.timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download weather-station data from five meteorological agencies, normalize each source independently, and merge into unified climate dataset',
    schedule_interval='@daily',
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    tags=['climate', 'fan_out_fan_in'],
) as dag:

    # Define file paths
    BASE_PATH = Path('/tmp/climate_data')
    BASE_PATH.mkdir(parents=True, exist_ok=True)

    NOAA_RAW_PATH = BASE_PATH / 'noaa_data.csv'
    ECMWF_RAW_PATH = BASE_PATH / 'ecmwf_data.csv'
    JMA_RAW_PATH = BASE_PATH / 'jma_data.csv'
    METOFFICE_RAW_PATH = BASE_PATH / 'metoffice_data.csv'
    BOM_RAW_PATH = BASE_PATH / 'bom_data.csv'

    NOAA_NORM_PATH = BASE_PATH / 'normalized_noaa_data.csv'
    ECMWF_NORM_PATH = BASE_PATH / 'normalized_ecmwf_data.csv'
    JMA_NORM_PATH = BASE_PATH / 'normalized_jma_data.csv'
    METOFFICE_NORM_PATH = BASE_PATH / 'normalized_metoffice_data.csv'
    BOM_NORM_PATH = BASE_PATH / 'normalized_bom_data.csv'

    MERGED_PATH = BASE_PATH / 'unified_climate_dataset.parquet'

    # Download functions
    def download_noaa():
        """Download NOAA weather-station CSV data from FTP."""
        # In a real implementation, use ftplib or similar for FTP
        # For demonstration, we'll simulate with a simple file creation
        import csv
        data = [
            ['station_id', 'timestamp', 'temperature', 'humidity', 'pressure'],
            ['NOAA001', '2024-01-01T00:00:00', '15.5', '65', '1013'],
            ['NOAA002', '2024-01-01T00:00:00', '16.2', '68', '1012'],
        ]
        with open(NOAA_RAW_PATH, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerows(data)
        print(f"Downloaded NOAA data to {NOAA_RAW_PATH}")

    def download_ecmwf():
        """Download ECMWF weather-station CSV data from API."""
        # Simulate API call
        url = "https://ecmwf.int/data/stations.csv"
        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            with open(ECMWF_RAW_PATH, 'wb') as f:
                f.write(response.content)
            print(f"Downloaded ECMWF data to {ECMWF_RAW_PATH}")
        except Exception as e:
            # In production, would log and handle appropriately
            # For demo, create sample file
            import csv
            data = [
                ['station_code', 'time', 'temp_c', 'rh_percent', 'hpa'],
                ['ECMWF_A', '2024-01-01 00:00', '14.8', '70', '1014'],
                ['ECMWF_B', '2024-01-01 00:00', '15.1', '72', '1013'],
            ]
            with open(ECMWF_RAW_PATH, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerows(data)
            print(f"Created sample ECMWF data at {ECMWF_RAW_PATH}")

    def download_jma():
        """Download JMA weather-station CSV data from API."""
        url = "https://jma.go.jp/weather/stations.csv"
        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            with open(JMA_RAW_PATH, 'wb') as f:
                f.write(response.content)
            print(f"Downloaded JMA data to {JMA_RAW_PATH}")
        except Exception:
            import csv
            data = [
                ['id', 'datetime', 'temp', 'humidity', 'pressure'],
                ['JMA_01', '2024-01-01T00:00:00Z', '13.5', '75', '1015'],
                ['JMA_02', '2024-01-01T00:00:00Z', '14.0', '73', '1014'],
            ]
            with open(JMA_RAW_PATH, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerows(data)
            print(f"Created sample JMA data at {JMA_RAW_PATH}")

    def download_metoffice():
        """Download MetOffice weather-station CSV data from API."""
        url = "https://metoffice.gov.uk/data/stations.csv"
        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            with open(METOFFICE_RAW_PATH, 'wb') as f:
                f.write(response.content)
            print(f"Downloaded MetOffice data to {METOFFICE_RAW_PATH}")
        except Exception:
            import csv
            data = [
                ['station', 'time_utc', 'temperature_c', 'humidity_pct', 'pressure_hpa'],
                ['MET_001', '2024-01-01 00:00:00', '12.5', '80', '1016'],
                ['MET_002', '2024-01-01 00:00:00', '13.0', '78', '1015'],
            ]
            with open(METOFFICE_RAW_PATH, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerows(data)
            print(f"Created sample MetOffice data at {METOFFICE_RAW_PATH}")

    def download_bom():
        """Download BOM weather-station CSV data from API."""
        url = "https://bom.gov.au/observations/stations.csv"
        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            with open(BOM_RAW_PATH, 'wb') as f:
                f.write(response.content)
            print(f"Downloaded BOM data to {BOM_RAW_PATH}")
        except Exception:
            import csv
            data = [
                ['station_id', 'observation_time', 'air_temp', 'rel_humidity', 'msl_pressure'],
                ['BOM_NSW001', '2024-01-01T10:00:00+10:00', '25.5', '55', '1012'],
                ['BOM_VIC001', '2024-01-01T10:00:00+10:00', '22.0', '60', '1013'],
            ]
            with open(BOM_RAW_PATH, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerows(data)
            print(f"Created sample BOM data at {BOM_RAW_PATH}")

    # Normalization functions
    def normalize_noaa():
        """Normalize NOAA data into shared target format."""
        import pandas as pd
        df = pd.read_csv(NOAA_RAW_PATH)
        # Example normalization: rename columns, convert units, etc.
        normalized_df = pd.DataFrame({
            'station_id': df['station_id'],
            'timestamp': pd.to_datetime(df['timestamp']),
            'temperature_c': pd.to_numeric(df['temperature']),
            'humidity_percent': pd.to_numeric(df['humidity']),
            'pressure_hpa': pd.to_numeric(df['pressure']),
            'source': 'NOAA'
        })
        normalized_df.to_csv(NOAA_NORM_PATH, index=False)
        print(f"Normalized NOAA data saved to {NOAA_NORM_PATH}")

    def normalize_ecmwf():
        """Normalize ECMWF data into shared target format."""
        import pandas as pd
        df = pd.read_csv(ECMWF_RAW_PATH)
        normalized_df = pd.DataFrame({
            'station_id': df['station_code'],
            'timestamp': pd.to_datetime(df['time']),
            'temperature_c': pd.to_numeric(df['temp_c']),
            'humidity_percent': pd.to_numeric(df['rh_percent']),
            'pressure_hpa': pd.to_numeric(df['hpa']),
            'source': 'ECMWF'
        })
        normalized_df.to_csv(ECMWF_NORM_PATH, index=False)
        print(f"Normalized ECMWF data saved to {ECMWF_NORM_PATH}")

    def normalize_jma():
        """Normalize JMA data into shared target format."""
        import pandas as pd
        df = pd.read_csv(JMA_RAW_PATH)
        normalized_df = pd.DataFrame({
            'station_id': df['id'],
            'timestamp': pd.to_datetime(df['datetime']),
            'temperature_c': pd.to_numeric(df['temp']),
            'humidity_percent': pd.to_numeric(df['humidity']),
            'pressure_hpa': pd.to_numeric(df['pressure']),
            'source': 'JMA'
        })
        normalized_df.to_csv(JMA_NORM_PATH, index=False)
        print(f"Normalized JMA data saved to {JMA_NORM_PATH}")

    def normalize_metoffice():
        """Normalize MetOffice data into shared target format."""
        import pandas as pd
        df = pd.read_csv(METOFFICE_RAW_PATH)
        normalized_df = pd.DataFrame({
            'station_id': df['station'],
            'timestamp': pd.to_datetime(df['time_utc']),
            'temperature_c': pd.to_numeric(df['temperature_c']),
            'humidity_percent': pd.to_numeric(df['humidity_pct']),
            'pressure_hpa': pd.to_numeric(df['pressure_hpa']),
            'source': 'MetOffice'
        })
        normalized_df.to_csv(METOFFICE_NORM_PATH, index=False)
        print(f"Normalized MetOffice data saved to {METOFFICE_NORM_PATH}")

    def normalize_bom():
        """Normalize BOM data into shared target format."""
        import pandas as pd
        df = pd.read_csv(BOM_RAW_PATH)
        normalized_df = pd.DataFrame({
            'station_id': df['station_id'],
            'timestamp': pd.to_datetime(df['observation_time']),
            'temperature_c': pd.to_numeric(df['air_temp']),
            'humidity_percent': pd.to_numeric(df['rel_humidity']),
            'pressure_hpa': pd.to_numeric(df['msl_pressure']),
            'source': 'BOM'
        })
        normalized_df.to_csv(BOM_NORM_PATH, index=False)
        print(f"Normalized BOM data saved to {BOM_NORM_PATH}")

    def merge_climate_data():
        """Merge normalized climate datasets into one unified output."""
        import pandas as pd
        files = [
            NOAA_NORM_PATH,
            ECMWF_NORM_PATH,
            JMA_NORM_PATH,
            METOFFICE_NORM_PATH,
            BOM_NORM_PATH,
        ]
        dfs = []
        for file_path in files:
            if file_path.exists():
                df = pd.read_csv(file_path)
                dfs.append(df)
            else:
                print(f"Warning: File {file_path} not found")
        
        if not dfs:
            raise ValueError("No normalized data files found")
        
        merged_df = pd.concat(dfs, ignore_index=True)
        merged_df.to_parquet(MERGED_PATH, index=False)
        print(f"Merged climate data saved to {MERGED_PATH}")
        print(f"Total records: {len(merged_df)}")

    # Define tasks
    download_noaa_task = PythonOperator(
        task_id='download_noaa',
        python_callable=download_noaa,
    )

    download_ecmwf_task = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_ecmwf,
    )

    download_jma_task = PythonOperator(
        task_id='download_jma',
        python_callable=download_jma,
    )

    download_metoffice_task = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_metoffice,
    )

    download_bom_task = PythonOperator(
        task_id='download_bom',
        python_callable=download_bom,
    )

    normalize_noaa_task = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_noaa,
    )

    normalize_ecmwf_task = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_ecmwf,
    )

    normalize_jma_task = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_jma,
    )

    normalize_metoffice_task = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_metoffice,
    )

    normalize_bom_task = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_bom,
    )

    merge_climate_data_task = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data,
    )

    # Set up dependencies
    download_noaa_task >> normalize_noaa_task
    download_ecmwf_task >> normalize_ecmwf_task
    download_jma_task >> normalize_jma_task
    download_metoffice_task >> normalize_metoffice_task
    download_bom_task >> normalize_bom_task

    normalize_noaa_task >> merge_climate_data_task
    normalize_ecmwf_task >> merge_climate_data_task
    normalize_jma_task >> merge_climate_data_task
    normalize_metoffice_task >> merge_climate_data_task
    normalize_bom_task >> merge_climate_data_task