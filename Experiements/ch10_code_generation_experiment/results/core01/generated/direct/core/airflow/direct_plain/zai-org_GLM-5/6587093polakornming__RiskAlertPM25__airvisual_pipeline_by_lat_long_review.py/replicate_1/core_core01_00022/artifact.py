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

import requests
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['airflow@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Configuration constants
CONFIG_FILE_PATH = '/opt/airflow/config/config.conf'
TEMP_JSON_PATH = '/opt/airflow/data/tmp_airvisual.json'
MAPPING_POLLUTION_PATH = '/opt/airflow/config/mapping_main_pollution.json'
MAPPING_WEATHER_PATH = '/opt/airflow/config/mapping_weather_code.json'

# AirVisual API parameters
CITY = 'Salaya'
STATE = 'Nakhon Pathom'
COUNTRY = 'Thailand'
LATITUDE = '13.79059242'
LONGITUDE = '100.32622308'
AIRVISUAL_API_URL = 'http://api.airvisual.com/v2/nearest_city'


def _read_api_key():
    """Read API key from config file or Airflow Variable."""
    api_key = None

    # Try reading from config file
    if os.path.exists(CONFIG_FILE_PATH):
        with open(CONFIG_FILE_PATH, 'r') as f:
            for line in f:
                line = line.strip()
                if line.startswith('api_key') or line.startswith('AIRVISUAL_API_KEY'):
                    if '=' in line:
                        api_key = line.split('=', 1)[1].strip()
                        break

    # Fallback to Airflow Variable or environment variable
    if not api_key:
        api_key = Variable.get('airvisual_api_key', default_var=os.environ.get('AIRVISUAL_API_KEY', ''))

    return api_key


def get_airvisual_data_hourly(**context):
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    api_key = _read_api_key()

    # Build API request parameters
    params = {
        'lat': LATITUDE,
        'lon': LONGITUDE,
        'key': api_key
    }

    # Make API request with timeout
    response = requests.get(AIRVISUAL_API_URL, params=params, timeout=30)
    response.raise_for_status()

    # Ensure data directory exists
    os.makedirs(os.path.dirname(TEMP_JSON_PATH), exist_ok=True)

    # Save response to temporary JSON file
    with open(TEMP_JSON_PATH, 'w') as f:
        json.dump(response.json(), f, indent=2)

    return TEMP_JSON_PATH


def read_data_airvisual(**context):
    """
    Read and validate the downloaded JSON data structure.
    """
    if not os.path.exists(TEMP_JSON_PATH):
        raise FileNotFoundError(f"Temporary JSON file not found: {TEMP_JSON_PATH}")

    with open(TEMP_JSON_PATH, 'r') as f:
        data = json.load(f)

    # Validate required fields in the response
    if 'status' not in data:
        raise ValueError("Missing required field: status")

    if data.get('status') != 'success':
        raise ValueError(f"API returned non-success status: {data.get('status')}")

    # Validate data structure
    api_data = data.get('data', {})
    if not api_data:
        raise ValueError("Missing or empty 'data' field in response")

    required_data_fields = ['location', 'current']
    for field in required_data_fields:
        if field not in api_data:
            raise ValueError(f"Missing required data field: {field}")

    # Validate nested structures
    location = api_data.get('location', {})
    current = api_data.get('current', {})

    if 'coordinates' not in location:
        raise ValueError("Missing 'coordinates' in location data")

    if 'pollution' not in current or 'weather' not in current:
        raise ValueError("Missing 'pollution' or 'weather' in current data")

    # Push validated data to XCom for downstream tasks
    context['ti'].xcom_push(key='validated_airvisual_data', value=data)

    return data


def load_data_airvisual_to_postgresql(**context):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    # Pull validated data from XCom
    validated_data = context['ti'].xcom_pull(
        task_ids='read_data_airvisual',
        key='validated_airvisual_data'
    )

    if not validated_data:
        # Fallback: read from file
        with open(TEMP_JSON_PATH, 'r') as f:
            validated_data = json.load(f)

    # Load mapping configurations
    pollution_mapping = {}
    weather_mapping = {}

    if os.path.exists(MAPPING_POLLUTION_PATH):
        with open(MAPPING_POLLUTION_PATH, 'r') as f:
            pollution_mapping = json.load(f)

    if os.path.exists(MAPPING_WEATHER_PATH):
        with open(MAPPING_WEATHER_PATH, 'r') as f:
            weather_mapping = json.load(f)

    # Extract data from API response
    api_data = validated_data.get('data', {})
    location = api_data.get('location', {})
    current = api_data.get('current', {})
    pollution = current.get('pollution', {})
    weather = current.get('weather', {})

    # Get PostgreSQL hook
    postgres_hook = PostgresHook(postgres_conn_id='postgres_conn')

    # Extract location coordinates
    location_coords = location.get('coordinates', [])
    longitude = location_coords[0] if len(location_coords) > 0 else LONGITUDE
    latitude = location_coords[1] if len(location_coords) > 1 else LATITUDE

    # Parse measurement timestamp
    timestamp_str = current.get('weather', {}).get('ts', datetime.utcnow().isoformat())
    try:
        if isinstance(timestamp_str, str):
            measurement_time = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
        else:
            measurement_time = datetime.utcnow()
    except (ValueError, AttributeError):
        measurement_time = datetime.utcnow()

    # Extract pollution data
    main_pollution_code = pollution.get('mainus', 'unknown')
    aqius = pollution.get('aqius', 0)
    aqicn = pollution.get('aqicn', 0)

    # Extract weather data
    temperature = weather.get('tp')
    humidity = weather.get('hu')
    wind_speed = weather.get('ws')

    # Get pollution mapping info
    pollution_info = pollution_mapping.get(main_pollution_code, {})
    pollution_name = pollution_info.get('name', main_pollution_code)
    pollution_unit = pollution_info.get('unit', 'AQI')

    # Insert into DimLocationTable with duplicate check
    location_result = postgres_hook.get_first(
        "SELECT location_id FROM \"dimLocationTable\" WHERE latitude = %s AND longitude = %s",
        parameters=(latitude, longitude)
    )

    if not location_result:
        postgres_hook.run(
            """
            INSERT INTO \"dimLocationTable\" (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            """,
            parameters=(CITY, STATE, COUNTRY, latitude, longitude)
        )
        location_result = postgres_hook.get_first(
            "SELECT location_id FROM \"dimLocationTable\" WHERE latitude = %s AND longitude = %s",
            parameters=(latitude, longitude)
        )

    location_id = location_result[0] if location_result else None

    # Insert into DimDateTimeTable with duplicate check
    datetime_result = postgres_hook.get_first(
        "SELECT datetime_id FROM \"dimDateTimeTable\" WHERE measurement_time = %s",
        parameters=(measurement_time,)
    )

    if not datetime_result:
        postgres_hook.run(
            """
            INSERT INTO \"dimDateTimeTable\" (measurement_time, year, month, day, hour)
            VALUES (%s, %s, %s, %s, %s)
            """,
            parameters=(
                measurement_time,
                measurement_time.year,
                measurement_time.month,
                measurement_time.day,
                measurement_time.hour
            )
        )
        datetime_result = postgres_hook.get_first(
            "SELECT datetime_id FROM \"dimDateTimeTable\" WHERE measurement_time = %s",
            parameters=(measurement_time,)
        )

    datetime_id = datetime_result[0] if datetime_result else None

    # Insert into DimMainPollutionTable with duplicate check
    pollution_result = postgres_hook.get_first(
        "SELECT pollution_id FROM \"dimMainPollutionTable\" WHERE pollution_code = %s",
        parameters=(main_pollution_code,)
    )

    if not pollution_result:
        postgres_hook.run(
            """
            INSERT INTO \"dimMainPollutionTable\" (pollution_code, pollution_name, unit)
            VALUES (%s, %s, %s)
            """,
            parameters=(main_pollution_code, pollution_name, pollution_unit)
        )
        pollution_result = postgres_hook.get_first(
            "SELECT pollution_id FROM \"dimMainPollutionTable\" WHERE pollution_code = %s",
            parameters=(main_pollution_code,)
        )

    pollution_id = pollution_result[0] if pollution_result else None

    # Insert into FactAirVisualTable with duplicate check
    existing_fact = postgres_hook.get_first(
        """
        SELECT fact_id FROM \"factairvisualtable\"
        WHERE location_id = %s AND datetime_id = %s
        """,
        parameters=(location_id, datetime_id)
    )

    if not existing_fact:
        postgres_hook.run(
            """
            INSERT INTO \"factairvisualtable\"
            (location_id, datetime_id, pollution_id, aqius, aqicn, temperature, humidity, wind_speed)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            parameters=(
                location_id,
                datetime_id,
                pollution_id,
                aqius,
                aqicn,
                temperature,
                humidity,
                wind_speed
            )
        )

    return 'Data loaded successfully'


# Define the DAG
with DAG(
    dag_id='airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API and load into PostgreSQL',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['environmental_monitoring', 'airvisual', 'air_quality'],
) as dag:

    # Task 1: Fetch data from AirVisual API
    get_airvisual_data_hourly_task = PythonOperator(
        task_id='get_airvisual_data_hourly',
        python_callable=get_airvisual_data_hourly,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    # Task 2: Read and validate JSON data
    read_data_airvisual_task = PythonOperator(
        task_id='read_data_airvisual',
        python_callable=read_data_airvisual,
    )

    # Task 3: Load data to PostgreSQL
    load_data_airvisual_to_postgresql_task = PythonOperator(
        task_id='load_data_airvisual_to_postgresql',
        python_callable=load_data_airvisual_to_postgresql,
    )

    # Define task dependencies (linear topology)
    get_airvisual_data_hourly_task >> read_data_airvisual_task >> load_data_airvisual_to_postgresql_task