from datetime import datetime, timedelta
import json
import os
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable

# Default arguments
default_args = {
    'owner': 'polakornming',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=1),
}

# DAG definition
dag = DAG(
    'airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API and load into PostgreSQL',
    schedule_interval=None,  # Unknown schedule
    catchup=False,           # Unknown catchup behavior
    start_date=datetime(2023, 1, 1),
    tags=['environmental_monitoring'],
)


# Configuration paths
CONFIG_FILE = '/opt/airflow/config/config.conf'
TMP_JSON_FILE = '/opt/airflow/data/tmp_airvisual.json'
MAPPING_POLLUTION_FILE = '/opt/airflow/config/mapping_main_pollution.json'
MAPPING_WEATHER_FILE = '/opt/airflow/config/mapping_weather_code.json'

# API parameters
API_PARAMS = {
    'CITY': 'Salaya',
    'STATE': 'Nakhon Pathom',
    'COUNTRY': 'Thailand',
    'LATITUDE': '13.79059242',
    'LONGITUDE': '100.32622308',
}


def get_airvisual_data_hourly(**context):
    """Fetch hourly air-quality data from AirVisual API and save to temp JSON file."""
    # Load config to get API key
    if not os.path.exists(CONFIG_FILE):
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")
    
    config = {}
    with open(CONFIG_FILE, 'r') as f:
        for line in f:
            if '=' in line:
                key, val = line.strip().split('=', 1)
                config[key] = val

    api_key = config.get('AIRVISUAL_API_KEY')
    if not api_key:
        raise ValueError("AIRVISUAL_API_KEY not found in config file")

    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        'lat': API_PARAMS['LATITUDE'],
        'lon': API_PARAMS['LONGITUDE'],
        'key': api_key
    }

    response = requests.get(url, params=params)
    response.raise_for_status()

    data = response.json()
    os.makedirs(os.path.dirname(TMP_JSON_FILE), exist_ok=True)
    with open(TMP_JSON_FILE, 'w') as f:
        json.dump(data, f)


def read_data_airvisual(**context):
    """Read and validate the downloaded JSON data structure."""
    if not os.path.exists(TMP_JSON_FILE):
        raise FileNotFoundError(f"Temporary JSON file not found: {TMP_JSON_FILE}")

    with open(TMP_JSON_FILE, 'r') as f:
        data = json.load(f)

    # Basic validation: check expected structure
    if 'status' not in data or data['status'] != 'success':
        raise ValueError("Invalid AirVisual API response: status is not 'success'")

    if 'data' not in data:
        raise ValueError("Invalid AirVisual API response: missing 'data' field")

    # Validation passed; no output needed beyond file existence


def load_data_airvisual_to_postgresql(**context):
    """Transform validated data and load into PostgreSQL fact and dimension tables."""
    # Load main data
    with open(TMP_JSON_FILE, 'r') as f:
        airvisual_data = json.load(f)

    # Load mapping files
    with open(MAPPING_POLLUTION_FILE, 'r') as f:
        pollution_mapping = json.load(f)

    with open(MAPPING_WEATHER_FILE, 'r') as f:
        weather_mapping = json.load(f)

    data = airvisual_data['data']

    # Extract components
    location = data['city']
    state = data['state']
    country = data['country']
    location_id = f"{location}_{state}_{country}"

    dt_info = data['current']['weather']
    dt_timestamp = dt_info['ts']  # ISO8601 string

    pollution_info = data['current']['pollution']
    main_pollution = pollution_info.get('mainus', 'unknown')
    main_pollution_mapped = pollution_mapping.get(main_pollution, main_pollution)

    weather_code = dt_info.get('ic', 'unknown')
    weather_desc = weather_mapping.get(weather_code, weather_code)

    # Connect to PostgreSQL
    pg_hook = PostgresHook(postgres_conn_id='postgres_conn')
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    try:
        # Insert into dimLocationTable (avoid duplicates)
        cursor.execute("""
            INSERT INTO dimLocationTable (location_id, city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_id) DO NOTHING;
        """, (
            location_id,
            location,
            state,
            country,
            API_PARAMS['LATITUDE'],
            API_PARAMS['LONGITUDE']
        ))

        # Insert into dimDateTimeTable (avoid duplicates)
        cursor.execute("""
            INSERT INTO dimDateTimeTable (timestamp_iso)
            VALUES (%s)
            ON CONFLICT (timestamp_iso) DO NOTHING;
        """, (dt_timestamp,))

        # Insert into dimMainPollutionTable (avoid duplicates)
        cursor.execute("""
            INSERT INTO dimMainPollutionTable (pollution_code, pollution_description)
            VALUES (%s, %s)
            ON CONFLICT (pollution_code) DO NOTHING;
        """, (main_pollution, main_pollution_mapped))

        # Get IDs for fact table
        cursor.execute("SELECT location_id FROM dimLocationTable WHERE location_id = %s;", (location_id,))
        loc_id = cursor.fetchone()[0]

        cursor.execute("SELECT datetime_id FROM dimDateTimeTable WHERE timestamp_iso = %s;", (dt_timestamp,))
        dt_id = cursor.fetchone()[0]

        cursor.execute("SELECT pollution_id FROM dimMainPollutionTable WHERE pollution_code = %s;", (main_pollution,))
        pol_id = cursor.fetchone()[0]

        # Insert fact record (avoid duplicates by composite key)
        cursor.execute("""
            INSERT INTO factairvisualtable (location_id, datetime_id, pollution_id, aqius, aqicn, temperature, humidity, weather_code, weather_desc)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_id, datetime_id) DO NOTHING;
        """, (
            loc_id,
            dt_id,
            pol_id,
            pollution_info.get('aqius'),
            pollution_info.get('aqicn'),
            dt_info.get('tp'),
            dt_info.get('hu'),
            weather_code,
            weather_desc
        ))

        conn.commit()
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cursor.close()
        conn.close()


# Define tasks
get_airvisual_data_hourly_task = PythonOperator(
    task_id='get_airvisual_data_hourly',
    python_callable=get_airvisual_data_hourly,
    retries=2,
    retry_delay=timedelta(minutes=5),
    dag=dag,
)

read_data_airvisual_task = PythonOperator(
    task_id='read_data_airvisual',
    python_callable=read_data_airvisual,
    dag=dag,
)

load_data_airvisual_to_postgresql_task = PythonOperator(
    task_id='load_data_airvisual_to_postgresql',
    python_callable=load_data_airvisual_to_postgresql,
    dag=dag,
)

# Set dependencies
get_airvisual_data_hourly_task >> read_data_airvisual_task >> load_data_airvisual_to_postgresql_task