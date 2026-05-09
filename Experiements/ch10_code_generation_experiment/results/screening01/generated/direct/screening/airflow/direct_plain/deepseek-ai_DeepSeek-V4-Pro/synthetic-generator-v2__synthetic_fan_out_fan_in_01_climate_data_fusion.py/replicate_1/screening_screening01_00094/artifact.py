from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import requests
import pandas as pd
import os

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Output directory for data artifacts
DATA_DIR = '/tmp/climate_data'
os.makedirs(DATA_DIR, exist_ok=True)

# URLs for data sources
URLS = {
    'noaa': 'ftp://noaa.gov/weather/stations.csv',
    'ecmwf': 'https://ecmwf.int/data/stations.csv',
    'jma': 'https://jma.go.jp/weather/stations.csv',
    'metoffice': 'https://metoffice.gov.uk/data/stations.csv',
    'bom': 'https://bom.gov.au/observations/stations.csv',
}

def download_data(source, **context):
    """Download weather station data from a given source."""
    url = URLS[source]
    output_file = os.path.join(DATA_DIR, f'{source}_data.csv')
    
    # For FTP, we would need ftplib, but using requests for HTTP sources
    # For NOAA FTP, we'll attempt HTTP as fallback or use requests with FTP support
    try:
        if url.startswith('ftp://'):
            # Simple FTP download using requests (may need additional handling)
            import urllib.request
            urllib.request.urlretrieve(url, output_file)
        else:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            with open(output_file, 'wb') as f:
                f.write(response.content)
        print(f"Downloaded {source} data to {output_file}")
    except Exception as e:
        print(f"Error downloading {source} data: {e}")
        raise

def normalize_data(source, **context):
    """Normalize downloaded data into shared target format."""
    input_file = os.path.join(DATA_DIR, f'{source}_data.csv')
    output_file = os.path.join(DATA_DIR, f'normalized_{source}_data.csv')
    
    try:
        # Read the raw CSV
        df = pd.read_csv(input_file)
        
        # Basic normalization: standardize column names, handle missing values
        # This is a simplified normalization - in production, this would be more sophisticated
        df.columns = [col.strip().lower().replace(' ', '_') for col in df.columns]
        
        # Ensure standard columns exist (example columns for weather data)
        standard_columns = ['station_id', 'timestamp', 'temperature', 'humidity', 'pressure', 'wind_speed']
        for col in standard_columns:
            if col not in df.columns:
                df[col] = None
        
        # Select and order standard columns
        df = df[standard_columns]
        
        # Save normalized data
        df.to_csv(output_file, index=False)
        print(f"Normalized {source} data saved to {output_file}")
    except Exception as e:
        print(f"Error normalizing {source} data: {e}")
        raise

def merge_climate_data(**context):
    """Merge all normalized datasets into one unified output."""
    sources = ['noaa', 'ecmwf', 'jma', 'metoffice', 'bom']
    merged_df = pd.DataFrame()
    
    try:
        for source in sources:
            input_file = os.path.join(DATA_DIR, f'normalized_{source}_data.csv')
            if os.path.exists(input_file):
                df = pd.read_csv(input_file)
                df['source'] = source  # Add source identifier
                merged_df = pd.concat([merged_df, df], ignore_index=True)
            else:
                print(f"Warning: Normalized data for {source} not found at {input_file}")
        
        # Save merged dataset
        output_file = os.path.join(DATA_DIR, 'unified_climate_dataset.parquet')
        merged_df.to_parquet(output_file, index=False)
        print(f"Merged climate dataset saved to {output_file} with {len(merged_df)} records")
    except Exception as e:
        print(f"Error merging climate data: {e}")
        raise

# Define the DAG
with DAG(
    dag_id='climate_data_fusion_pipeline',
    default_args=default_args,
    description='Download weather-station data from five meteorological agencies, normalize each source independently, and merge the normalized outputs into one unified climate dataset.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['climate', 'data-fusion', 'fan-out-fan-in'],
) as dag:

    # Download tasks (fan-out)
    download_noaa = PythonOperator(
        task_id='download_noaa',
        python_callable=download_data,
        op_kwargs={'source': 'noaa'},
    )

    download_ecmwf = PythonOperator(
        task_id='download_ecmwf',
        python_callable=download_data,
        op_kwargs={'source': 'ecmwf'},
    )

    download_jma = PythonOperator(
        task_id='download_jma',
        python_callable=download_data,
        op_kwargs={'source': 'jma'},
    )

    download_metoffice = PythonOperator(
        task_id='download_metoffice',
        python_callable=download_data,
        op_kwargs={'source': 'metoffice'},
    )

    download_bom = PythonOperator(
        task_id='download_bom',
        python_callable=download_data,
        op_kwargs={'source': 'bom'},
    )

    # Normalize tasks (one per source)
    normalize_noaa = PythonOperator(
        task_id='normalize_noaa',
        python_callable=normalize_data,
        op_kwargs={'source': 'noaa'},
    )

    normalize_ecmwf = PythonOperator(
        task_id='normalize_ecmwf',
        python_callable=normalize_data,
        op_kwargs={'source': 'ecmwf'},
    )

    normalize_jma = PythonOperator(
        task_id='normalize_jma',
        python_callable=normalize_data,
        op_kwargs={'source': 'jma'},
    )

    normalize_metoffice = PythonOperator(
        task_id='normalize_metoffice',
        python_callable=normalize_data,
        op_kwargs={'source': 'metoffice'},
    )

    normalize_bom = PythonOperator(
        task_id='normalize_bom',
        python_callable=normalize_data,
        op_kwargs={'source': 'bom'},
    )

    # Merge task (fan-in)
    merge_climate_data = PythonOperator(
        task_id='merge_climate_data',
        python_callable=merge_climate_data,
    )

    # Define dependencies: download -> normalize -> merge
    download_noaa >> normalize_noaa
    download_ecmwf >> normalize_ecmwf
    download_jma >> normalize_jma
    download_metoffice >> normalize_metoffice
    download_bom >> normalize_bom

    normalize_noaa >> merge_climate_data
    normalize_ecmwf >> merge_climate_data
    normalize_jma >> merge_climate_data
    normalize_metoffice >> merge_climate_data
    normalize_bom >> merge_climate_data