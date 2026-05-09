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
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Configuration constants
CONFIG_FILE = '/opt/airflow/config/config.conf'
TEMP_JSON_FILE = '/opt/airflow/data/tmp_airvisual.json'
MAPPING_POLLUTION_FILE = '/opt/airflow/config/mapping_main_pollution.json'
MAPPING_WEATHER_FILE = '/opt/airflow/config/mapping_weather_code.json'

# AirVisual API parameters
CITY = 'Salaya'
STATE = 'Nakhon Pathom'
COUNTRY = 'Thailand'
LATITUDE = '13.79059242'
LONGITUDE = '100.32622308'
API_URL = 'http://api.airvisual.com/v2/nearest_city'


def get_airvisual_data_hourly(**context):
    """
    Fetch hourly air-quality data from the AirVisual API
    and persist it as a temporary JSON file.
    """
    # Read API key from config file
    api_key = None
    if os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE, 'r') as f:
            for line in f:
                if line.startswith('api_key='):
                    api_key = line.strip().split('=', 1)[1]
                    break

    if not api_key:
        # Fallback to environment variable
        api_key = os.environ.get('AIRVISUAL_API_KEY', 'demo')

    # Build API request parameters
    params = {
        'lat': LATITUDE,
        'lon': LONGITUDE,
        'key': api_key
    }

    # Make API request
    response = requests.get(API_URL, params=params, timeout=30)
    response.raise_for_status()

    # Ensure data directory exists
    os.makedirs(os.path.dirname(TEMP_JSON_FILE), exist_ok=True)

    # Save response to temporary JSON file
    with open(TEMP_JSON_FILE, 'w') as f:
        json.dump(response.json(), f)

    print(f"Successfully fetched and saved data to {TEMP_JSON_FILE}")
    return TEMP_JSON_FILE


def read_data_airvisual(**context):
    """
    Read and validate the downloaded JSON data structure.
    """
    if not os.path.exists(TEMP_JSON_FILE):
        raise FileNotFoundError(f"Temporary JSON file not found: {TEMP_JSON_FILE}")

    with open(TEMP_JSON_FILE, 'r') as f:
        data = json.load(f)

    # Validate required fields in the response
    if 'status' not in data:
        raise ValueError("Missing 'status' field in API response")

    if data.get('status') != 'success':
        raise ValueError(f"API returned non-success status: {data.get('status')}")

    if 'data' not in data:
        raise ValueError("Missing 'data' field in API response")

    airvisual_data = data['data']

    # Validate required data fields
    required_fields = ['location', 'current']
    for field in required_fields:
        if field not in airvisual_data:
            raise ValueError(f"Missing required field '{field}' in data")

    # Validate pollution data
    if 'pollution' not in airvisual_data.get('current', {}):
        raise ValueError("Missing 'pollution' data in current measurements")

    # Validate weather data
    if 'weather' not in airvisual_data.get('current', {}):
        raise ValueError("Missing 'weather' data in current measurements")

    print("Data validation successful")
    location_coords = airvisual_data.get('location', {}).get('coordinates', 'N/A')
    print(f"Location: {location_coords}")
    weather_ts = airvisual_data.get('current', {}).get('weather', {}).get('ts', 'N/A')
    print(f"Timestamp: {weather_ts}")

    # Push validated data to XCom for downstream tasks
    context['ti'].xcom_push(key='validated_airvisual_data', value=airvisual_data)

    return airvisual_data


def load_data_airvisual_to_postgresql(**context):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    # Read the temporary JSON file
    with open(TEMP_JSON_FILE, 'r') as f:
        data = json.load(f)

    airvisual_data = data['data']

    # Load mapping configurations
    pollution_mapping = {}
    weather_mapping = {}

    if os.path.exists(MAPPING_POLLUTION_FILE):
        with open(MAPPING_POLLUTION_FILE, 'r') as f:
            pollution_mapping = json.load(f)

    if os.path.exists(MAPPING_WEATHER_FILE):
        with open(MAPPING_WEATHER_FILE, 'r') as f:
            weather_mapping = json.load(f)

    # Get PostgreSQL hook
    postgres_hook = PostgresHook(postgres_conn_id='postgres_conn')

    # Extract location data
    location = airvisual_data.get('location', {})
    coordinates = location.get('coordinates', [])
    latitude = coordinates[1] if len(coordinates) > 1 else float(LATITUDE)
    longitude = coordinates[0] if len(coordinates) > 0 else float(LONGITUDE)

    # Extract current measurements
    current = airvisual_data.get('current', {})
    pollution = current.get('pollution', {})
    weather = current.get('weather', {})

    # Get timestamp
    timestamp_str = weather.get('ts', datetime.utcnow().isoformat())
    try:
        measurement_time = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
    except (ValueError, TypeError):
        measurement_time = datetime.utcnow()

    # Dimension: Location - check for existing record to avoid duplicates
    location_id = None
    location_query = """
        SELECT location_id FROM "dimLocationTable"
        WHERE latitude = %s AND longitude = %s
    """
    result = postgres_hook.get_first(location_query, parameters=(latitude, longitude))

    if result:
        location_id = result[0]
    else:
        insert_location_query = """
            INSERT INTO "dimLocationTable" (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING location_id
        """
        result = postgres_hook.get_first(
            insert_location_query,
            parameters=(CITY, STATE, COUNTRY, latitude, longitude)
        )
        location_id = result[0] if result else None

    # Dimension: DateTime - check for existing record to avoid duplicates
    datetime_id = None
    datetime_query = """
        SELECT datetime_id FROM "dimDateTimeTable"
        WHERE measurement_time = %s
    """
    result = postgres_hook.get_first(datetime_query, parameters=(measurement_time,))

    if result:
        datetime_id = result[0]
    else:
        insert_datetime_query = """
            INSERT INTO "dimDateTimeTable" (measurement_time, year, month, day, hour)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING datetime_id
        """
        result = postgres_hook.get_first(
            insert_datetime_query,
            parameters=(
                measurement_time,
                measurement_time.year,
                measurement_time.month,
                measurement_time.day,
                measurement_time.hour
            )
        )
        datetime_id = result[0] if result else None

    # Dimension: Main Pollution - check for existing record
    main_pollution_id = None
    main_pollution = pollution.get('mainus', 'pm25')

    # Apply pollution mapping if available
    if pollution_mapping and main_pollution in pollution_mapping:
        mapped_pollution = pollution_mapping[main_pollution]
    else:
        mapped_pollution = {'code': main_pollution, 'name': main_pollution.upper()}

    pollution_query = """
        SELECT pollution_id FROM "dimMainPollutionTable"
        WHERE pollution_code = %s
    """
    result = postgres_hook.get_first(
        pollution_query,
        parameters=(mapped_pollution.get('code', main_pollution),)
    )

    if result:
        main_pollution_id = result[0]
    else:
        insert_pollution_query = """
            INSERT INTO "dimMainPollutionTable" (pollution_code, pollution_name)
            VALUES (%s, %s)
            RETURNING pollution_id
        """
        result = postgres_hook.get_first(
            insert_pollution_query,
            parameters=(
                mapped_pollution.get('code', main_pollution),
                mapped_pollution.get('name', main_pollution.upper())
            )
        )
        main_pollution_id = result[0] if result else None

    # Fact: AirVisual measurements - check for duplicate before inserting
    fact_query = """
        SELECT fact_id FROM "factairvisualtable"
        WHERE location_id = %s AND datetime_id = %s
    """
    result = postgres_hook.get_first(
        fact_query,
        parameters=(location_id, datetime_id)
    )

    if not result:
        # Extract pollution values
        pm25_value = pollution.get('pm25', {})
        if isinstance(pm25_value, dict):
            pm25_conc = pm25_value.get('conc', 0)
        else:
            pm25_conc = pm25_value

        pm10_value = pollution.get('pm10', {})
        if isinstance(pm10_value, dict):
            pm10_conc = pm10_value.get('conc', 0)
        else:
            pm10_conc = pm10_value

        # Insert new fact record
        insert_fact_query = """
            INSERT INTO "factairvisualtable" (
                location_id, datetime_id, pollution_id,
                aqius, aqicn, pm25, pm10, temperature, humidity, pressure, wind_speed
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        postgres_hook.run(
            insert_fact_query,
            parameters=(
                location_id,
                datetime_id,
                main_pollution_id,
                pollution.get('aqius', 0),
                pollution.get('aqicn', 0),
                pm25_conc,
                pm10_conc,
                weather.get('tp', 0),
                weather.get('hu', 0),
                weather.get('pr', 0),
                weather.get('ws', 0)
            )
        )
        print("Successfully inserted new fact record")
    else:
        print(f"Duplicate record found for location_id={location_id}, "
              f"datetime_id={datetime_id}. Skipping insert.")

    print("Data load to PostgreSQL completed successfully")


# Define the DAG
with DAG(
    dag_id='airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API, '
                'validate JSON, and load into PostgreSQL',
    schedule_interval=None,
    start_date=days_ago(1),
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