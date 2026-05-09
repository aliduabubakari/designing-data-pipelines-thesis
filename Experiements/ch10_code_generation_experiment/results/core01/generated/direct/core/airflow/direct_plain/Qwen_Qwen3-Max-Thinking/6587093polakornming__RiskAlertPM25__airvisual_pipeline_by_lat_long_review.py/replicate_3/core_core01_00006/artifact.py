from datetime import datetime, timedelta
import json
import os
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable


default_args = {
    'owner': 'polakornming',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

def get_airvisual_data_hourly(**context):
    config_path = '/opt/airflow/config/config.conf'
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Config file not found at {config_path}")

    config = {}
    with open(config_path) as f:
        for line in f:
            if '=' in line:
                key, val = line.strip().split('=', 1)
                config[key] = val

    api_key = config.get('AIRVISUAL_API_KEY')
    if not api_key:
        raise ValueError("AIRVISUAL_API_KEY not found in config.conf")

    params = {
        'lat': '13.79059242',
        'lon': '100.32622308',
        'key': api_key
    }

    response = requests.get('http://api.airvisual.com/v2/nearest_city', params=params)
    response.raise_for_status()

    data = response.json()
    output_path = '/opt/airflow/data/tmp_airvisual.json'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(data, f)


def read_data_airvisual(**context):
    input_path = '/opt/airflow/data/tmp_airvisual.json'
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input JSON file not found at {input_path}")

    with open(input_path) as f:
        data = json.load(f)

    if data.get('status') != 'success':
        raise ValueError(f"Invalid API response: {data.get('data')}")

    # Basic validation: ensure required fields exist
    required_keys = ['city', 'state', 'country', 'location', 'current']
    for key in required_keys:
        if key not in data['data']:
            raise KeyError(f"Missing required key in API response: {key}")

    # Mark as validated by writing a simple flag or just pass through
    # In this linear flow, we just ensure no exception is raised


def load_data_airvisual_to_postgresql(**context):
    json_path = '/opt/airflow/data/tmp_airvisual.json'
    pollution_map_path = '/opt/airflow/config/mapping_main_pollution.json'
    weather_map_path = '/opt/airflow/config/mapping_weather_code.json'

    for path in [json_path, pollution_map_path, weather_map_path]:
        if not os.path.exists(path):
            raise FileNotFoundError(f"Required file not found: {path}")

    with open(json_path) as f:
        airvisual_data = json.load(f)['data']

    with open(pollution_map_path) as f:
        pollution_map = json.load(f)

    with open(weather_map_path) as f:
        weather_map = json.load(f)

    # Extract components
    location = airvisual_data['location']
    current = airvisual_data['current']
    pollution = current['pollution']
    weather = current['weather']

    # Prepare dimension records
    dt_record = {
        'ts': pollution['ts'],
        'timestamp': datetime.fromisoformat(pollution['ts'].replace('Z', '+00:00')),
        'hour': datetime.fromisoformat(pollution['ts'].replace('Z', '+00:00')).hour,
        'day': datetime.fromisoformat(pollution['ts'].replace('Z', '+00:00')).day,
        'month': datetime.fromisoformat(pollution['ts'].replace('Z', '+00:00')).month,
        'year': datetime.fromisoformat(pollution['ts'].replace('Z', '+00:00')).year,
    }

    location_record = {
        'city': airvisual_data['city'],
        'state': airvisual_data['state'],
        'country': airvisual_data['country'],
        'latitude': location['coordinates'][1],
        'longitude': location['coordinates'][0],
    }

    main_pollution_key = pollution.get('mainus', 'unknown')
    main_pollution_desc = pollution_map.get(main_pollution_key, 'Unknown')

    main_pollution_record = {
        'main_pollution_code': main_pollution_key,
        'main_pollution_description': main_pollution_desc,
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
    """, dt_record)

    # Upsert dimLocationTable (using composite key: city, state, country)
    cursor.execute("""
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (%(city)s, %(state)s, %(country)s, %(latitude)s, %(longitude)s)
        ON CONFLICT (city, state, country) DO NOTHING;
    """, location_record)

    # Upsert dimMainPollutionTable
    cursor.execute("""
        INSERT INTO dimMainPollutionTable (main_pollution_code, main_pollution_description)
        VALUES (%(main_pollution_code)s, %(main_pollution_description)s)
        ON CONFLICT (main_pollution_code) DO NOTHING;
    """, main_pollution_record)

    # Get foreign keys
    cursor.execute("SELECT datetime_id FROM dimDateTimeTable WHERE ts = %s;", (dt_record['ts'],))
    datetime_id = cursor.fetchone()[0]

    cursor.execute("""
        SELECT location_id FROM dimLocationTable
        WHERE city = %s AND state = %s AND country = %s;
    """, (location_record['city'], location_record['state'], location_record['country']))
    location_id = cursor.fetchone()[0]

    cursor.execute("""
        SELECT main_pollution_id FROM dimMainPollutionTable
        WHERE main_pollution_code = %s;
    """, (main_pollution_record['main_pollution_code'],))
    main_pollution_id = cursor.fetchone()[0]

    # Insert fact record (with duplicate guard via composite key or ignore)
    fact_record = {
        'datetime_id': datetime_id,
        'location_id': location_id,
        'main_pollution_id': main_pollution_id,
        'aqius': pollution['aqius'],
        'mainus': pollution['mainus'],
        'aqicn': pollution['aqicn'],
        'maincn': pollution['maincn'],
        'ts': pollution['ts'],
        'temperature': weather.get('tp'),
        'pressure': weather.get('pr'),
        'humidity': weather.get('hu'),
        'wind_speed': weather.get('ws'),
        'wind_direction': weather.get('wd'),
        'icon': weather.get('ic'),
    }

    cursor.execute("""
        INSERT INTO factairvisualtable (
            datetime_id, location_id, main_pollution_id,
            aqius, mainus, aqicn, maincn, ts,
            temperature, pressure, humidity, wind_speed, wind_direction, icon
        )
        VALUES (
            %(datetime_id)s, %(location_id)s, %(main_pollution_id)s,
            %(aqius)s, %(mainus)s, %(aqicn)s, %(maincn)s, %(ts)s,
            %(temperature)s, %(pressure)s, %(humidity)s, %(wind_speed)s, %(wind_direction)s, %(icon)s
        )
        ON CONFLICT (ts, location_id) DO NOTHING;
    """, fact_record)

    conn.commit()
    cursor.close()
    conn.close()


with DAG(
    'airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='AirVisual Lat/Long Review Pipeline',
    schedule_interval=None,  # Unknown schedule
    start_date=datetime(2023, 1, 1),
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