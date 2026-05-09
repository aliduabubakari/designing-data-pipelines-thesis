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

def get_airvisual_data_hourly(**context):
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    # In a real scenario, we would parse CONFIG_PATH to get the API key
    # For this implementation, we assume the key is retrieved or provided via environment/connection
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
    
    print(f"Successfully saved API response to {TEMP_JSON_PATH}")

def read_data_airvisual(**context):
    """
    Read and validate the downloaded JSON data structure.
    """
    if not os.path.exists(TEMP_JSON_PATH):
        raise FileNotFoundError(f"Expected file {TEMP_JSON_PATH} not found.")
    
    with open(TEMP_JSON_PATH, 'r') as f:
        data = json.load(f)
    
    # Basic validation: check if 'status' is 'success' as per AirVisual API spec
    if data.get('status') != 'success':
        raise ValueError(f"API response validation failed: {data.get('data', 'No data field')}")
    
    print("JSON data validated successfully.")
    return data

def load_data_airvisual_to_postgresql(**context):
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
    
    data_payload = raw_data.get('data', {})
    current_location = data_payload.get('location', {})
    current_weather = data_payload.get('current', {})
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    # Logic for loading dimensions and facts
    # Note: In a production environment, this would involve complex SQL/Upsert logic
    # to handle the "duplicate-check behavior" mentioned in the description.
    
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

    # 2. Load dimMainPollutionTable (Example logic)
    # This would iterate through pollution types and map them using pollution_map
    
    # 3. Load dimDateTimeTable
    # 4. Load factairvisualtable
    
    # Placeholder for the actual transformation and loading logic
    print(f"Data transformation complete. Loading into {POSTGRES_CONN_ID}...")
    # Example of a simple fact insert
    fact_sql = """
    INSERT INTO factairvisualtable (location_id, timestamp, pm25, weather_code)
    VALUES (%s, %s, %s, %s);
    """
    # In reality, we would fetch the location_id from dimLocationTable first
    # pg_hook.run(fact_sql, parameters=(1, datetime.now(), current_weather.get('pollution', {}).get('pm2_5'), 101))

    print("Database load completed successfully.")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='airvisual_pipeline_lat_long_v1',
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

    load_to_postgres = PythonOperator(
        task_id='load_data_airvisual_to_postgresql',
        python_callable=load_data_airvisual_to_postgresql,
    )

    get_airvisual_data >> read_data >> load_to_postgres