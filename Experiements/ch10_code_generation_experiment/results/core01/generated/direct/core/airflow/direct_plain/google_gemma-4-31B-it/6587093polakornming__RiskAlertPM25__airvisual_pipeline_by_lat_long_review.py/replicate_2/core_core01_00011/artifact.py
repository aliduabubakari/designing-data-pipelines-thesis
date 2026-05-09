import os
import json
import requests
import configparser
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Constants
CONFIG_PATH = 'config/config.conf'
TMP_JSON_PATH = '/opt/airflow/data/tmp_airvisual.json'
POLLUTION_MAPPING_PATH = '/opt/airflow/config/mapping_main_pollution.json'
WEATHER_MAPPING_PATH = '/opt/airflow/config/mapping_weather_code.json'
POSTGRES_CONN_ID = 'postgres_conn'

def get_airvisual_data_hourly(**kwargs):
    """Fetch hourly air-quality data from AirVisual API and save to JSON."""
    config = configparser.ConfigParser()
    config.read(CONFIG_PATH)
    
    api_key = config.get('DEFAULT', 'api_key', fallback='your_api_key_here')
    
    params = {
        'key': api_key,
        'city': 'Salaya',
        'state': 'Nakhon Pathom',
        'country': 'Thailand',
        'lat': '13.79059242',
        'lon': '100.32622308'
    }
    
    # Using the nearest_city endpoint as per pipeline description
    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    os.makedirs(os.path.dirname(TMP_JSON_PATH), exist_ok=True)
    with open(TMP_JSON_PATH, 'w') as f:
        json.dump(response.json(), f)

def read_data_airvisual(**kwargs):
    """Read and validate the downloaded JSON data structure."""
    if not os.path.exists(TMP_JSON_PATH):
        raise FileNotFoundError(f"Expected file {TMP_JSON_PATH} not found.")
    
    with open(TMP_JSON_PATH, 'r') as f:
        data = json.load(f)
    
    # Basic validation: check if status is success
    if data.get('status') != 'success':
        raise ValueError(f"API returned unsuccessful status: {data.get('status')}")
    
    # Push to XCom for downstream visibility if needed
    return data

def load_data_airvisual_to_postgresql(**kwargs):
    """Transform and load data into PostgreSQL fact and dimension tables."""
    # Load data and mappings
    with open(TMP_JSON_PATH, 'r') as f:
        data = json.load(f)
    
    with open(POLLUTION_MAPPING_PATH, 'r') as f:
        pollution_map = json.load(f)
        
    with open(WEATHER_MAPPING_PATH, 'r') as f:
        weather_map = json.load(f)

    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    # Extract core data
    payload = data.get('data', {})
    city_info = payload.get('city', {})
    current_data = payload.get('current', {})
    
    # Example transformation and loading logic
    # In a real scenario, this would involve iterating through the JSON and 
    # performing UPSERTs to handle the "duplicate-check behavior"
    
    # 1. dimLocationTable
    location_sql = """
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (city, state, country) DO NOTHING;
    """
    pg_hook.run(location_sql, parameters=(
        city_info.get('name'), 
        city_info.get('state'), 
        city_info.get('country'), 
        city_info.get('location', {}).get('lat'), 
        city_info.get('location', {}).get('lon')
    ))

    # 2. dimMainPollutionTable (using mapping)
    # Logic: Map the main pollutant from API to the mapping file
    main_pollutant = current_data.get('pollution', {}).get('mainus')
    mapped_pollutant = pollution_map.get(main_pollutant, "Unknown")
    
    pollution_sql = "INSERT INTO dimMainPollutionTable (pollutant_name) VALUES (%s) ON CONFLICT DO NOTHING;"
    pg_hook.run(pollution_sql, parameters=(mapped_pollutant,))

    # 3. dimDateTimeTable
    ts = current_data.get('pollution', {}).get('ts')
    dt_sql = "INSERT INTO dimDateTimeTable (timestamp) VALUES (%s) ON CONFLICT DO NOTHING;"
    pg_hook.run(dt_sql, parameters=(ts,))

    # 4. factairvisualtable
    fact_sql = """
        INSERT INTO factairvisualtable (timestamp, location_id, pollutant_id, value)
        VALUES (%s, (SELECT id FROM dimLocationTable WHERE city=%s LIMIT 1), 
                (SELECT id FROM dimMainPollutionTable WHERE pollutant_name=%s LIMIT 1), %s)
        ON CONFLICT DO NOTHING;
    """
    pg_hook.run(fact_sql, parameters=(
        ts, 
        city_info.get('name'), 
        mapped_pollutant, 
        current_data.get('pollution', {}).get('aqius')
    ))

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    dag_id='airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API and load to PostgreSQL',
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:

    get_airvisual_data_hourly_task = PythonOperator(
        task_id='get_airvisual_data_hourly',
        python_callable=get_airvisual_data_hourly,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    read_data_airvisual_task = PythonOperator(
        task_id='read_data_airvisual',
        python_callable=read_data_airvisual,
    )

    load_data_airvisual_to_postgresql_task = PythonOperator(
        task_id='load_data_airvisual_to_postgresql',
        python_callable=load_data_airvisual_to_postgresql,
    )

    get_airvisual_data_hourly_task >> read_data_airvisual_task >> load_data_airvisual_to_postgresql_task