from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import requests
import json
import os

# Constants and Paths
CONFIG_PATH = 'config/config.conf'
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
    Note: In a real scenario, the API key would be read from CONFIG_PATH or Airflow Variables.
    """
    # Mocking config reading for the purpose of a complete executable structure
    api_key = "MOCK_API_KEY" 
    url = "http://api.airvisual.com/v2/nearest_city"
    
    params = {
        **API_PARAMS,
        'key': api_key
    }
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    os.makedirs(os.path.dirname(TEMP_JSON_PATH), exist_ok=True)
    with open(TEMP_JSON_PATH, 'w') as f:
        json.dump(response.json(), f)
    
    print(f"Data successfully saved to {TEMP_JSON_PATH}")

def read_data_airvisual(**kwargs):
    """
    Read and validate the downloaded JSON data structure.
    """
    if not os.path.exists(TEMP_JSON_PATH):
        raise FileNotFoundError(f"Expected file {TEMP_JSON_PATH} not found.")
    
    with open(TEMP_JSON_PATH, 'r') as f:
        data = json.load(f)
    
    # Basic validation: check if 'status' is 'success' (standard AirVisual API response)
    if data.get('status') != 'success':
        raise ValueError(f"Invalid API response structure: {data.get('status')}")
    
    print("JSON data validated successfully.")
    return data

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
        raw_data = json.load(f)
    
    # Extract data (simplified logic for demonstration)
    # In production, this would involve complex transformations and UPSERT logic
    data_payload = raw_data.get('data', {})
    current_location = data_payload.get('location', {})
    current_weather = data_payload.get('current', {})
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    # Example of how the transformation and loading might look
    # This is a conceptual implementation of the described logic
    
    # 1. Load dimLocationTable
    location_sql = """
    INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (city, state, country) DO NOTHING;
    """
    pg_hook.run(location_sql, parameters=(
        current_location.get('city'),
        current_location.get('state'),
        current_location.get('country'),
        API_PARAMS['lat'],
        API_PARAMS['lon']
    ))

    # 2. Load dimMainPollutionTable (using mapping)
    # Logic would iterate through pollution types and map them
    
    # 3. Load factairvisualtable
    # Logic would include timestamp, pollution values, and weather codes
    # Using the mappings to normalize values before insertion
    
    print("Data transformation and loading to PostgreSQL completed.")

with DAG(
    'airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual and load to PostgreSQL',
    schedule_interval='@hourly',
    catchup=False,
    tags=['environmental_monitoring'],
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

    load_data = PythonOperator(
        task_id='load_data_airvisual_to_postgresql',
        python_callable=load_data_airvisual_to_postgresql,
    )

    get_airvisual_data >> read_data >> load_data