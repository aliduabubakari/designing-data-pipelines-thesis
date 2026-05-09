from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.dates import days_ago
from airflow.models import Variable
import json
import requests
import logging
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def get_airvisual_data_hourly(**kwargs):
    import configparser
    import requests
    
    config = configparser.ConfigParser()
    config.read('/opt/airflow/config/config.conf')
    api_key = config['DEFAULT']['API_KEY']
    
    params = {
        'city': 'Salaya',
        'state': 'Nakhon Pathom',
        'country': 'Thailand',
        'lat': 13.79059242,
        'lon': 100.32622308,
        'key': api_key
    }
    
    response = requests.get('http://api.airvisual.com/v2/nearest_city', params=params)
    response.raise_for_status()
    
    with open('/opt/airflow/data/tmp_airvisual.json', 'w') as f:
        json.dump(response.json(), f)

def read_data_airvisual(**kwargs):
    with open('/opt/airflow/data/tmp_airvisual.json', 'r') as f:
        data = json.load(f)
    
    # Basic validation
    required_fields = ['status', 'data']
    if not all(field in data for field in required_fields):
        raise ValueError("Invalid JSON structure: missing required fields")
    
    if data['status'] != 'success':
        raise ValueError(f"API returned non-success status: {data['status']}")
    
    logging.info("AirVisual data validated successfully")
    return data

def load_data_airvisual_to_postgresql(**kwargs):
    import pandas as pd
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='read_data_airvisual')
    
    # Load mapping files
    with open('/opt/airflow/config/mapping_main_pollution.json', 'r') as f:
        pollution_mapping = json.load(f)
    
    with open('/opt/airflow/config/mapping_weather_code.json', 'r') as f:
        weather_mapping = json.load(f)
    
    # Extract data
    current_data = data['data']['current']
    pollution_data = current_data['pollution']
    weather_data = current_data['weather']
    location_data = data['data']['city']
    
    # Transform data
    fact_data = {
        'timestamp': current_data['ts'],
        'location_id': location_data['geo'][0],  # Assuming geo contains unique identifier
        'pollution_id': pollution_data['aqius'],
        'temperature': weather_data['tp'],
        'humidity': weather_data['hu'],
        'pressure': weather_data['pr'],
        'wind_speed': weather_data['ws'],
        'wind_direction': weather_data['wd']
    }
    
    dim_date_time_data = {
        'timestamp': current_data['ts'],
        'hour': datetime.fromtimestamp(current_data['ts']).hour,
        'day': datetime.fromtimestamp(current_data['ts']).day,
        'month': datetime.fromtimestamp(current_data['ts']).month,
        'year': datetime.fromtimestamp(current_data['ts']).year
    }
    
    dim_location_data = {
        'location_id': location_data['geo'][0],
        'city': location_data['city'],
        'state': location_data['state'],
        'country': location_data['country'],
        'latitude': location_data['geo'][1],
        'longitude': location_data['geo'][2]
    }
    
    dim_pollution_data = {
        'pollution_id': pollution_data['aqius'],
        'aqi_level': pollution_data['aqius'],
        'main_pollutant': pollution_data['mainus'],
        'pollution_category': pollution_mapping.get(str(pollution_data['aqius']), 'Unknown')
    }
    
    # Load to PostgreSQL
    pg_hook = PostgresHook(postgres_conn_id='postgres_conn')
    
    # Insert into dimension tables first (with conflict handling)
    insert_dim_date_time = """
    INSERT INTO dimDateTimeTable (timestamp, hour, day, month, year)
    VALUES (%(timestamp)s, %(hour)s, %(day)s, %(month)s, %(year)s)
    ON CONFLICT (timestamp) DO NOTHING
    """
    
    insert_dim_location = """
    INSERT INTO dimLocationTable (location_id, city, state, country, latitude, longitude)
    VALUES (%(location_id)s, %(city)s, %(state)s, %(country)s, %(latitude)s, %(longitude)s)
    ON CONFLICT (location_id) DO NOTHING
    """
    
    insert_dim_pollution = """
    INSERT INTO dimMainPollutionTable (pollution_id, aqi_level, main_pollutant, pollution_category)
    VALUES (%(pollution_id)s, %(aqi_level)s, %(main_pollutant)s, %(pollution_category)s)
    ON CONFLICT (pollution_id) DO NOTHING
    """
    
    # Insert into fact table
    insert_fact = """
    INSERT INTO factairvisualtable (timestamp, location_id, pollution_id, temperature, humidity, pressure, wind_speed, wind_direction)
    VALUES (%(timestamp)s, %(location_id)s, %(pollution_id)s, %(temperature)s, %(humidity)s, %(pressure)s, %(wind_speed)s, %(wind_direction)s)
    """
    
    pg_hook.run(insert_dim_date_time, parameters=dim_date_time_data)
    pg_hook.run(insert_dim_location, parameters=dim_location_data)
    pg_hook.run(insert_dim_pollution, parameters=dim_pollution_data)
    pg_hook.run(insert_fact, parameters=fact_data)
    
    logging.info("Data loaded successfully into PostgreSQL")

with DAG(
    'airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch AirVisual data and load to PostgreSQL',
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:

    get_airvisual_data = PythonOperator(
        task_id='get_airvisual_data_hourly',
        python_callable=get_airvisual_data_hourly,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    read_airvisual_data = PythonOperator(
        task_id='read_data_airvisual',
        python_callable=read_data_airvisual,
    )

    load_to_postgresql = PythonOperator(
        task_id='load_data_airvisual_to_postgresql',
        python_callable=load_data_airvisual_to_postgresql,
    )

    get_airvisual_data >> read_airvisual_data >> load_to_postgresql