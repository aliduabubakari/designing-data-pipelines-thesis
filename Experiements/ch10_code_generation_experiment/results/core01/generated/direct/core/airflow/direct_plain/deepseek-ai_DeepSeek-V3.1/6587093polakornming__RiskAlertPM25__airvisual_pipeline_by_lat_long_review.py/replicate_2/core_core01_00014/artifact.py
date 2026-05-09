from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
import json
import requests
import configparser
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

def get_airvisual_data_hourly(**kwargs):
    config = configparser.ConfigParser()
    config.read('/opt/airflow/config/config.conf')
    api_key = config.get('airvisual', 'api_key')
    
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
    
    required_keys = ['status', 'data']
    if not all(key in data for key in required_keys):
        raise ValueError("Invalid JSON structure: missing required keys")
    
    if data['status'] != 'success':
        raise ValueError("API returned non-success status")
    
    return data

def load_data_airvisual_to_postgresql(**kwargs):
    ti = kwargs['ti']
    airvisual_data = ti.xcom_pull(task_ids='read_data_airvisual')
    
    with open('/opt/airflow/config/mapping_main_pollution.json', 'r') as f:
        pollution_mapping = json.load(f)
    
    with open('/opt/airflow/config/mapping_weather_code.json', 'r') as f:
        weather_mapping = json.load(f)
    
    data = airvisual_data['data']
    current = data['current']
    pollution = current['pollution']
    weather = current['weather']
    
    postgres_hook = PostgresHook(postgres_conn_id='postgres_conn')
    conn = postgres_hook.get_conn()
    cursor = conn.cursor()
    
    # Load dimDateTimeTable
    ts = datetime.fromtimestamp(weather['ts'])
    cursor.execute("""
        INSERT INTO dimDateTimeTable (timestamp, hour, day, month, year)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
    """, (ts, ts.hour, ts.day, ts.month, ts.year))
    
    # Load dimLocationTable
    cursor.execute("""
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
    """, (data['city'], data['state'], data['country'], data['location']['coordinates'][1], data['location']['coordinates'][0]))
    
    # Load dimMainPollutionTable
    pollution_level = pollution_mapping.get(str(pollution['aqius']), 'Unknown')
    cursor.execute("""
        INSERT INTO dimMainPollutionTable (pollution_level, aqius, aqicn)
        VALUES (%s, %s, %s)
        ON CONFLICT DO NOTHING
    """, (pollution_level, pollution['aqius'], pollution['aqicn']))
    
    # Load factairvisualtable
    weather_condition = weather_mapping.get(str(weather['ic']), 'Unknown')
    cursor.execute("""
        INSERT INTO factairvisualtable (timestamp, city, pollution_level, temperature, humidity, pressure, wind_speed, weather_condition)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
    """, (ts, data['city'], pollution_level, weather['tp'], weather['hu'], weather['pr'], weather['ws'], weather_condition))
    
    conn.commit()
    cursor.close()
    conn.close()

with DAG(
    'airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API and load into PostgreSQL',
    schedule_interval=None,
    start_date=days_ago(1),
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