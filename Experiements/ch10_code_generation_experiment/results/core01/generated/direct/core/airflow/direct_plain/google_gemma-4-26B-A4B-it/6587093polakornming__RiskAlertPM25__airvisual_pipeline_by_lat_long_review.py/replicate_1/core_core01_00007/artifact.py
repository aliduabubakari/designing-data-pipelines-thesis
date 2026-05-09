from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import requests
import json
import os

# Constants and Paths
CONFIG_PATH = '/opt/airflow/config/config.conf'
TEMP_JSON_PATH = '/opt/airflow/data/tmp_airvisual.json'
POLLUTION_MAPPING_PATH = '/opt/airflow/config/mapping_main_pollution.json'
WEATHER_MAPPING_PATH = '/opt/airflow/config/mapping_weather_code.json'
POSTGRES_CONN_ID = 'postgres_conn'

# API Parameters
API_PARAMS = {
    'city': 'Salaya',
    'state': 'Nakhon Pathom',
    'country': 'Thailand',
    'lat': '13.79059242',
    'lon': '100.32622308'
}

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def get_airvisual_data_hourly(**kwargs):
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    # In a real scenario, we would parse CONFIG_PATH to get the API Key
    # For this implementation, we assume the key is retrieved or provided via environment/config
    api_key = "YOUR_AIRVISUAL_API_KEY" 
    url = "http://api.airvisual.com/v2/nearest_city"
    
    params = {
        **API_PARAMS,
        'key': api_key
    }
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    data = response.json()
    
    # Ensure directory exists
    os.makedirs(os.path.dirname(TEMP_JSON_PATH), exist_ok=True)
    
    with open(TEMP_JSON_PATH, 'w') as f:
        json.dump(data, f)
    
    print(f"Data successfully saved to {TEMP_JSON_PATH}")

def read_data_airvisual(**kwargs):
    """
    Read and validate the downloaded JSON data structure.
    """
    if not os.path.exists(TEMP_JSON_PATH):
        raise FileNotFoundError(f"Expected file {TEMP_JSON_PATH} not found.")
    
    with open(TEMP_JSON_PATH, 'r') as f:
        data = json.load(f)
    
    # Basic validation: check if 'status' is 'success' as per AirVisual API spec
    if data.get('status') != 'success':
        raise ValueError(f"API response status is not success: {data.get('status')}")
    
    if 'data' not in data:
        raise KeyError("JSON payload missing 'data' key.")
    
    print("JSON data validated successfully.")
    return True

def load_data_airvisual_to_postgresql(**kwargs):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    # Load mappings
    with open(POLLUTION_MAPPING_PATH, 'r') as f:
        pollution_map = json.load(f)
    with open(WEATHER_MAPPING_PATH, 'r') as f:
        weather_map = json.load(f)
        
    # Load raw data
    with open(TEMP_JSON_PATH, 'r') as f:
        raw_data = json.load(f)['data']
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    # Example logic for processing and loading
    # In a production environment, this would involve complex transformations
    # and UPSERT logic to prevent duplicates.
    
    # 1. Extract values from raw_data (simplified example)
    city = raw_data.get('city', {}).get('name')
    lat = raw_data.get('location', {}).get('coordinates', {}).get('latitude')
    lon = raw_data.get('location', {}).get('coordinates', {}).get('longitude')
    aqi = raw_data.get('current', {}).get('pollution', {}).get('aqius')
    
    # 2. Load Dimensions (Simplified)
    # dimLocationTable
    pg_hook.run("""
        INSERT INTO dimLocationTable (city, latitude, longitude)
        VALUES (%s, %s, %s)
        ON CONFLICT (city, latitude, longitude) DO NOTHING;
    """, parameters=(city, lat, lon))
    
    # dimMainPollutionTable
    # (Assuming mapping logic is applied here)
    pollution_type = "PM2.5" # Derived from mapping
    pg_hook.run("""
        INSERT INTO dimMainPollutionTable (pollution_type)
        VALUES (%s)
        ON CONFLICT (pollution_type) DO NOTHING;
    """, parameters=(pollution_type,))

    # 3. Load Fact Table
    # factairvisualtable
    pg_hook.run("""
        INSERT INTO factairvisualtable (location_id, pollution_value, timestamp)
        SELECT id, %s, NOW()
        FROM dimLocationTable
        WHERE city = %s AND latitude = %s AND longitude = %s
        ON CONFLICT DO NOTHING;
    """, parameters=(aqi, city, lat, lon))

    print("Data loading to PostgreSQL completed successfully.")

with DAG(
    dag_id='airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual and load to PostgreSQL',
    schedule_interval='@hourly',
    catchup=False,
    tags=['environmental_monitoring', 'airvisual'],
) as dag:

    get_airvisual_data = PythonOperator(
        task_id='get_airvisual_data_hourly',
        python_callable=get_airvisual_data_hourly,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    read_data = PythonOperator(
        task_id='read_data_airvisual',
        python_callable=read_data_airvisual,
    )

    load_to_postgres = PythonOperator(
        task_id='load_data_airvisual_to_postgresql',
        python_callable=load_data_airvisual_to_postgresql,
    )

    # Define dependencies
    get_airvisual_data >> read_data >> load_to_postgres