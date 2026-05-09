"""
AirVisual Lat/Long Review Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py
Name: airvisual_pipeline_lat_long_v1
Purpose: Fetch hourly air-quality data from the AirVisual API for a fixed location,
         validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.
"""

from datetime import datetime, timedelta
import json
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Configuration constants
CONFIG_FILE_PATH = 'config/config.conf'
TEMP_JSON_PATH = '/opt/airflow/data/tmp_airvisual.json'
POLLUTION_MAPPING_PATH = '/opt/airflow/config/mapping_main_pollution.json'
WEATHER_MAPPING_PATH = '/opt/airflow/config/mapping_weather_code.json'

# AirVisual API parameters
CITY = 'Salaya'
STATE = 'Nakhon Pathom'
COUNTRY = 'Thailand'
LATITUDE = '13.79059242'
LONGITUDE = '100.32622308'


def get_airvisual_data_hourly(**context):
    """
    Fetch hourly air-quality data from the AirVisual API
    and persist it as a temporary JSON file.
    """
    api_key = os.environ.get('AIRVISUAL_API_KEY', 'default_api_key')

    if os.path.exists(CONFIG_FILE_PATH):
        with open(CONFIG_FILE_PATH, 'r') as f:
            for line in f:
                line = line.strip()
                if line.startswith('api_key') and '=' in line:
                    api_key = line.split('=', 1)[1].strip().strip('"').strip("'")
                    break

    base_url = 'http://api.airvisual.com/v2/nearest_city'
    params = {
        'lat': LATITUDE,
        'lon': LONGITUDE,
        'key': api_key
    }

    response = requests.get(base_url, params=params, timeout=30)
    response.raise_for_status()

    os.makedirs(os.path.dirname(TEMP_JSON_PATH), exist_ok=True)

    with open(TEMP_JSON_PATH, 'w') as f:
        json.dump(response.json(), f)

    return TEMP_JSON_PATH


def read_data_airvisual(**context):
    """
    Read and validate the downloaded JSON data structure.
    """
    with open(TEMP_JSON_PATH, 'r') as f:
        data = json.load(f)

    if 'status' not in data:
        raise ValueError("Missing 'status' field in API response")

    if data.get('status') != 'success':
        raise ValueError(f"API returned non-success status: {data.get('status')}")

    if 'data' not in data:
        raise ValueError("Missing 'data' field in API response")

    airvisual_data = data['data']

    required_keys = ['location', 'current']
    for key in required_keys:
        if key not in airvisual_data:
            raise ValueError(f"Missing required key '{key}' in airvisual data")

    context['ti'].xcom_push(key='validated_airvisual_data', value=airvisual_data)

    return airvisual_data


def load_data_airvisual_to_postgresql(**context):
    """
    Transform validated air-quality data and load fact and dimension
    tables into PostgreSQL.
    """
    with open(TEMP_JSON_PATH, 'r') as f:
        data = json.load(f)

    airvisual_data = data.get('data', {})

    pollution_mapping = {}
    weather_mapping = {}

    if os.path.exists(POLLUTION_MAPPING_PATH):
        with open(POLLUTION_MAPPING_PATH, 'r') as f:
            pollution_mapping = json.load(f)

    if os.path.exists(WEATHER_MAPPING_PATH):
        with open(WEATHER_MAPPING_PATH, 'r') as f:
            weather_mapping = json.load(f)

    postgres_hook = PostgresHook(postgres_conn_id='postgres_conn')

    location = airvisual_data.get('location', {})
    current = airvisual_data.get('current', {})
    pollution = current.get('pollution', {})

    location_name = location.get('name', CITY)
    location_state = location.get('state', STATE)
    location_country = location.get('country', COUNTRY)
    location_coordinates = location.get('coordinates', [LONGITUDE, LATITUDE])

    lat_val = location_coordinates[1] if len(location_coordinates) > 1 else float(LATITUDE)
    lon_val = location_coordinates[0] if location_coordinates else float(LONGITUDE)

    location_query = """
        SELECT location_id FROM dimLocationTable
        WHERE city = %s AND state = %s AND country = %s
    """
    result = postgres_hook.get_first(
        location_query,
        parameters=(location_name, location_state, location_country)
    )

    if result:
        location_id = result[0]
    else:
        insert_location_query = """
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING location_id
        """
        location_id = postgres_hook.get_first(
            insert_location_query,
            parameters=(location_name, location_state, location_country, lat_val, lon_val)
        )[0]

    ts = current.get('ts', datetime.now().isoformat())
    if isinstance(ts, str):
        dt = datetime.fromisoformat(ts.replace('Z', '+00:00'))
    else:
        dt = datetime.now()

    datetime_query = """
        SELECT datetime_id FROM dimDateTimeTable
        WHERE measurement_timestamp = %s
    """
    result = postgres_hook.get_first(datetime_query, parameters=(dt,))

    if result:
        datetime_id = result[0]
    else:
        insert_datetime_query = """
            INSERT INTO dimDateTimeTable (measurement_timestamp, year, month, day, hour)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING datetime_id
        """
        datetime_id = postgres_hook.get_first(
            insert_datetime_query,
            parameters=(dt, dt.year, dt.month, dt.day, dt.hour)
        )[0]

    main_pollution = pollution.get('mainus', 'pm25')
    aqi_us = pollution.get('aqius', 0)

    pollution_query = """
        SELECT pollution_id FROM dimMainPollutionTable
        WHERE pollution_type = %s
    """
    result = postgres_hook.get_first(pollution_query, parameters=(main_pollution,))

    if result:
        pollution_id = result[0]
    else:
        insert_pollution_query = """
            INSERT INTO dimMainPollutionTable (pollution_type, aqi_value)
            VALUES (%s, %s)
            RETURNING pollution_id
        """
        pollution_id = postgres_hook.get_first(
            insert_pollution_query,
            parameters=(main_pollution, aqi_us)
        )[0]

    fact_query = """
        SELECT 1 FROM factairvisualtable
        WHERE location_id = %s AND datetime_id = %s
    """
    result = postgres_hook.get_first(
        fact_query,
        parameters=(location_id, datetime_id)
    )

    if not result:
        insert_fact_query = """
            INSERT INTO factairvisualtable (location_id, datetime_id, pollution_id, aqi_us, aqi_cn)
            VALUES (%s, %s, %s, %s, %s)
        """
        postgres_hook.run(
            insert_fact_query,
            parameters=(
                location_id,
                datetime_id,
                pollution_id,
                pollution.get('aqius', 0),
                pollution.get('aqicn', 0)
            )
        )

    return 'Data loaded successfully'


with DAG(
    dag_id='airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API and load to PostgreSQL',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['environmental_monitoring', 'airvisual', 'air_quality'],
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