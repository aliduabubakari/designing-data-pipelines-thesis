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
    
    api_key = config.get('airvisual', 'api_key', fallback='your_default_api_key')
    
    # Parameters as specified in pipeline description
    params = {
        'city': 'Salaya',
        'state': 'Nakhon Pathom',
        'country': 'Thailand',
        'lat': '13.79059242',
        'lon': '100.32622308'
    }
    
    # Using the nearest_city endpoint as per description
    url = f"http://api.airvisual.com/v2/nearest_city?lat={params['lat']}&lon={params['lon']}&key={api_key}"
    
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()
    
    os.makedirs(os.path.dirname(TMP_JSON_PATH), exist_ok=True)
    with open(TMP_JSON_PATH, 'w') as f:
        json.dump(data, f)

def read_data_airvisual(**kwargs):
    """Read and validate the downloaded JSON data structure."""
    if not os.path.exists(TMP_JSON_PATH):
        raise FileNotFoundError(f"Expected file {TMP_JSON_PATH} not found.")
    
    with open(TMP_JSON_PATH, 'r') as f:
        data = json.load(f)
    
    # Basic validation of the AirVisual API response structure
    if data.get('status') != 'success':
        raise ValueError(f"API returned unsuccessful status: {data.get('status')}")
    
    if 'data' not in data:
        raise KeyError("API response missing 'data' field")
    
    # Push to XCom for downstream visibility if needed
    return True

def load_data_airvisual_to_postgresql(**kwargs):
    """Transform and load data into PostgreSQL fact and dimension tables."""
    # Load data and mappings
    with open(TMP_JSON_PATH, 'r') as f:
        raw_data = json.load(f)['data']
    
    with open(POLLUTION_MAPPING_PATH, 'r') as f:
        pollution_map = json.load(f)
        
    with open(WEATHER_MAPPING_PATH, 'r') as f:
        weather_map = json.load(f)

    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    # Extracting values from the API response
    city = raw_data['city']
    state = raw_data['state']
    country = raw_data['country']
    pollution_data = raw_data['pollution']
    
    # Example transformation and loading logic
    # In a real scenario, this would iterate through the pollution data and apply mappings
    
    # 1. Load dimLocationTable
    pg_hook.run(
        "INSERT INTO dimLocationTable (city, state, country) VALUES (%s, %s, %s) "
        "ON CONFLICT DO NOTHING", 
        parameters=(city, state, country)
    )
    
    # 2. Load dimDateTimeTable
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    pg_hook.run(
        "INSERT INTO dimDateTimeTable (timestamp) VALUES (%s) ON CONFLICT DO NOTHING", 
        parameters=(now,)
    )
    
    # 3. Load dimMainPollutionTable (using mapping)
    # This is a conceptual implementation of the mapping logic
    for pollutant, value in pollution_data.items():
        mapped_name = pollution_map.get(pollutant, pollutant)
        pg_hook.run(
            "INSERT INTO dimMainPollutionTable (pollutant_name) VALUES (%s) ON CONFLICT DO NOTHING", 
            parameters=(mapped_name,)
        )

    # 4. Load factairvisualtable
    # Conceptual insert of the fact record
    pg_hook.run(
        "INSERT INTO factairvisualtable (location_id, time_id, value) "
        "SELECT location_id, time_id, %s FROM dimLocationTable, dimDateTimeTable "
        "WHERE city = %s AND timestamp = %s",
        parameters=(pollution_data.get('aqius', 0), city, now)
    )

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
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