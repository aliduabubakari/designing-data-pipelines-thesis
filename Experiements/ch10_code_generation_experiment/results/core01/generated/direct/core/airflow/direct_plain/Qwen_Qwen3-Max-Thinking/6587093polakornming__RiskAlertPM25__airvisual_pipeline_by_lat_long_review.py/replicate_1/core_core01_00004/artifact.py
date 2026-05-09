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
    'retry_delay': timedelta(minutes=5),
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


def get_airvisual_data_hourly(**context):
    """Fetch hourly air-quality data from AirVisual API and save to temp JSON file."""
    # Load config
    config = {}
    if os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE) as f:
            for line in f:
                if '=' in line:
                    key, val = line.strip().split('=', 1)
                    config[key] = val

    # Use parameters from config or fallback to defaults
    params = {
        'lat': config.get('LATITUDE', '13.79059242'),
        'lon': config.get('LONGITUDE', '100.32622308'),
        'key': config.get('AIRVISUAL_API_KEY', Variable.get('airvisual_api_key', default_var='')),
    }

    response = requests.get('http://api.airvisual.com/v2/nearest_city', params=params)
    response.raise_for_status()

    data = response.json()

    # Ensure directory exists
    os.makedirs(os.path.dirname(TMP_JSON_FILE), exist_ok=True)

    with open(TMP_JSON_FILE, 'w') as f:
        json.dump(data, f)


def read_data_airvisual(**context):
    """Read and validate the downloaded JSON data structure."""
    if not os.path.exists(TMP_JSON_FILE):
        raise FileNotFoundError(f"Temporary JSON file not found: {TMP_JSON_FILE}")

    with open(TMP_JSON_FILE) as f:
        data = json.load(f)

    # Basic validation: check expected structure
    if 'data' not in data or 'city' not in data['data']:
        raise ValueError("Invalid JSON structure: missing 'data.city'")

    # Validation passed; no output needed beyond file existence


def load_data_airvisual_to_postgresql(**context):
    """Transform validated data and load into PostgreSQL fact and dimension tables."""
    # Load main data
    with open(TMP_JSON_FILE) as f:
        airvisual_data = json.load(f)['data']

    # Load mappings
    with open(MAPPING_POLLUTION_FILE) as f:
        pollution_mapping = json.load(f)

    with open(MAPPING_WEATHER_FILE) as f:
        weather_mapping = json.load(f)

    # Extract components
    city = airvisual_data['city']
    state = airvisual_data['state']
    country = airvisual_data['country']
    location = airvisual_data['location']
    current = airvisual_data['current']

    # Build dimension records
    datetime_record = {
        'ts': current['pollution']['ts'],
        'timestamp': current['pollution']['ts'],
        'hour': datetime.fromisoformat(current['pollution']['ts'].replace('Z', '+00:00')).hour,
        'day': datetime.fromisoformat(current['pollution']['ts'].replace('Z', '+00:00')).day,
        'month': datetime.fromisoformat(current['pollution']['ts'].replace('Z', '+00:00')).month,
        'year': datetime.fromisoformat(current['pollution']['ts'].replace('Z', '+00:00')).year,
    }

    location_record = {
        'city': city,
        'state': state,
        'country': country,
        'latitude': location['coordinates'][1],
        'longitude': location['coordinates'][0],
    }

    # Map pollution level
    aqius = current['pollution']['aqius']
    main_pollution = None
    for level, (low, high) in pollution_mapping.items():
        if low <= aqius <= high:
            main_pollution = level
            break

    main_pollution_record = {
        'main_pollution': main_pollution,
        'aqius': aqius,
        'aqicn': current['pollution']['aqicn'],
    }

    # Fact record
    fact_record = {
        'ts': current['pollution']['ts'],
        'city': city,
        'state': state,
        'country': country,
        'latitude': location['coordinates'][1],
        'longitude': location['coordinates'][0],
        'aqius': aqius,
        'main_pollution': main_pollution,
        'temperature': current['weather']['tp'],
        'pressure': current['weather']['pr'],
        'humidity': current['weather']['hu'],
        'wind_speed': current['weather']['ws'],
        'wind_direction': current['weather']['wd'],
        'weather_code': weather_mapping.get(str(current['weather']['ic']), 'unknown'),
    }

    # Connect to PostgreSQL
    pg_hook = PostgresHook(postgres_conn_id='postgres_conn')
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    # Upsert dimDateTimeTable
    cursor.execute("""
        INSERT INTO dimDateTimeTable (ts, timestamp, hour, day, month, year)
        VALUES (%(ts)s, %(timestamp)s, %(hour)s, %(day)s, %(month)s, %(year)s)
        ON CONFLICT (ts) DO NOTHING;
    """, datetime_record)

    # Upsert dimLocationTable (using composite key)
    cursor.execute("""
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (%(city)s, %(state)s, %(country)s, %(latitude)s, %(longitude)s)
        ON CONFLICT (city, state, country) DO NOTHING;
    """, location_record)

    # Upsert dimMainPollutionTable
    cursor.execute("""
        INSERT INTO dimMainPollutionTable (main_pollution, aqius, aqicn)
        VALUES (%(main_pollution)s, %(aqius)s, %(aqicn)s)
        ON CONFLICT (main_pollution) DO NOTHING;
    """, main_pollution_record)

    # Upsert fact table
    cursor.execute("""
        INSERT INTO factairvisualtable (
            ts, city, state, country, latitude, longitude,
            aqius, main_pollution, temperature, pressure, humidity,
            wind_speed, wind_direction, weather_code
        )
        VALUES (
            %(ts)s, %(city)s, %(state)s, %(country)s, %(latitude)s, %(longitude)s,
            %(aqius)s, %(main_pollution)s, %(temperature)s, %(pressure)s, %(humidity)s,
            %(wind_speed)s, %(wind_direction)s, %(weather_code)s
        )
        ON CONFLICT (ts, city, state, country) DO NOTHING;
    """, fact_record)

    conn.commit()
    cursor.close()
    conn.close()


# Define tasks
task_get_data = PythonOperator(
    task_id='get_airvisual_data_hourly',
    python_callable=get_airvisual_data_hourly,
    retries=2,
    retry_delay=timedelta(minutes=5),
    dag=dag,
)

task_read_data = PythonOperator(
    task_id='read_data_airvisual',
    python_callable=read_data_airvisual,
    dag=dag,
)

task_load_data = PythonOperator(
    task_id='load_data_airvisual_to_postgresql',
    python_callable=load_data_airvisual_to_postgresql,
    dag=dag,
)

# Set dependencies
task_get_data >> task_read_data >> task_load_data