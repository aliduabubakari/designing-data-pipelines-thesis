import json
import os
from datetime import datetime, timedelta
from typing import Any, Dict

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API and load into PostgreSQL',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['environmental_monitoring'],
)

def get_airvisual_data_hourly(**kwargs):
    config_path = 'config/config.conf'
    config = {}
    if os.path.exists(config_path):
        with open(config_path, 'r') as f:
            for line in f:
                if '=' in line:
                    key, value = line.strip().split('=', 1)
                    config[key.strip()] = value.strip()
    api_key = config.get('API_KEY', '')
    if not api_key:
        raise ValueError("API_KEY not found in config file")

    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        'lat': 13.79059242,
        'lon': 100.32622308,
        'key': api_key,
    }
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    output_path = '/opt/airflow/data/tmp_airvisual.json'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(data, f, indent=2)
    kwargs['ti'].xcom_push(key='airvisual_data_path', value=output_path)

def read_data_airvisual(**kwargs):
    ti = kwargs['ti']
    data_path = ti.xcom_pull(task_ids='get_airvisual_data_hourly', key='airvisual_data_path')
    if not data_path or not os.path.exists(data_path):
        raise FileNotFoundError(f"Data file not found: {data_path}")

    with open(data_path, 'r') as f:
        data = json.load(f)

    required_keys = ['status', 'data']
    if not all(key in data for key in required_keys):
        raise ValueError("Invalid JSON structure: missing required keys")
    if data['status'] != 'success':
        raise ValueError(f"API returned non-success status: {data['status']}")

    validated_data = data['data']
    ti.xcom_push(key='validated_airvisual_data', value=validated_data)

def load_data_airvisual_to_postgresql(**kwargs):
    ti = kwargs['ti']
    validated_data = ti.xcom_pull(task_ids='read_data_airvisual', key='validated_airvisual_data')
    if not validated_data:
        raise ValueError("No validated data available")

    pollution_mapping_path = '/opt/airflow/config/mapping_main_pollution.json'
    weather_mapping_path = '/opt/airflow/config/mapping_weather_code.json'

    with open(pollution_mapping_path, 'r') as f:
        pollution_mapping = json.load(f)
    with open(weather_mapping_path, 'r') as f:
        weather_mapping = json.load(f)

    current = validated_data.get('current', {})
    pollution = current.get('pollution', {})
    weather = current.get('weather', {})
    city_data = validated_data.get('city', {})

    ts = pollution.get('ts', '')
    dt = datetime.fromisoformat(ts.replace('Z', '+00:00')) if ts else datetime.utcnow()

    pg_hook = PostgresHook(postgres_conn_id='postgres_conn')
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("""
            INSERT INTO "dimDateTimeTable" (datetime_key, year, month, day, hour, minute, second, timestamp)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (
            dt.strftime('%Y%m%d%H%M%S'),
            dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second,
            dt
        ))

        location_key = f"{city_data.get('city', 'Unknown')}_{city_data.get('state', 'Unknown')}_{city_data.get('country', 'Unknown')}"
        cursor.execute("""
            INSERT INTO "dimLocationTable" (location_key, city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (
            location_key,
            city_data.get('city', 'Unknown'),
            city_data.get('state', 'Unknown'),
            city_data.get('country', 'Unknown'),
            city_data.get('coordinates', {}).get('latitude', 0.0),
            city_data.get('coordinates', {}).get('longitude', 0.0)
        ))

        aqius = pollution.get('aqius', 0)
        main_pollutant = pollution.get('mainus', '')
        mapped_pollutant = pollution_mapping.get(main_pollutant, 'Unknown')
        cursor.execute("""
            INSERT INTO "dimMainPollutionTable" (pollution_key, main_pollutant, mapped_pollutant, aqius_threshold)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (main_pollutant, main_pollutant, mapped_pollutant, aqius))

        weather_code = weather.get('ic', '')
        mapped_weather = weather_mapping.get(weather_code, 'Unknown')
        cursor.execute("""
            INSERT INTO "factairvisualtable" (
                datetime_key, location_key, pollution_key, aqius, aqicn, temperature, pressure,
                humidity, wind_speed, wind_direction, weather_code, mapped_weather, ts
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (
            dt.strftime('%Y%m%d%H%M%S'),
            location_key,
            main_pollutant,
            aqius,
            pollution.get('aqicn', 0),
            weather.get('tp', 0),
            weather.get('pr', 0),
            weather.get('hu', 0),
            weather.get('ws', 0),
            weather.get('wd', 0),
            weather_code,
            mapped_weather,
            ts
        ))
        conn.commit()
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cursor.close()
        conn.close()

get_airvisual_data_hourly_task = PythonOperator(
    task_id='get_airvisual_data_hourly',
    python_callable=get_airvisual_data_hourly,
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

get_airvisual_data_hourly_task >> read_data_airvisual_task >> load_data_airvisual_to_postgresql_task