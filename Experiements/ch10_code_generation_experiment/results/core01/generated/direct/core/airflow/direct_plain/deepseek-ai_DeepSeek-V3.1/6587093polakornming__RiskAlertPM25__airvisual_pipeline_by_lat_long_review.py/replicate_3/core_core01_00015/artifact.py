from datetime import datetime, timedelta
import json
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

def get_airvisual_data_hourly(**kwargs):
    import configparser
    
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
    
    url = 'http://api.airvisual.com/v2/nearest_city'
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    data = response.json()
    with open('/opt/airflow/data/tmp_airvisual.json', 'w') as f:
        json.dump(data, f)

def read_data_airvisual(**kwargs):
    with open('/opt/airflow/data/tmp_airvisual.json', 'r') as f:
        data = json.load(f)
    
    if 'status' not in data or data['status'] != 'success':
        raise AirflowException('Invalid API response format')
    
    if 'data' not in data:
        raise AirflowException('Missing data in API response')
    
    return data

def load_data_airvisual_to_postgresql(**kwargs):
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='read_data_airvisual')
    
    with open('/opt/airflow/config/mapping_main_pollution.json', 'r') as f:
        pollution_mapping = json.load(f)
    
    with open('/opt/airflow/config/mapping_weather_code.json', 'r') as f:
        weather_mapping = json.load(f)
    
    current_data = data['data']['current']
    pollution_data = current_data['pollution']
    weather_data = current_data['weather']
    
    postgres_hook = PostgresHook(postgres_conn_id='postgres_conn')
    conn = postgres_hook.get_conn()
    cursor = conn.cursor()
    
    # Insert into dimLocationTable
    location_query = """
    INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (city, state, country) DO NOTHING
    RETURNING location_id;
    """
    cursor.execute(location_query, (
        data['data']['city'],
        data['data']['state'],
        data['data']['country'],
        data['data']['location']['coordinates'][1],
        data['data']['location']['coordinates'][0]
    ))
    location_id = cursor.fetchone()[0] if cursor.rowcount > 0 else None
    
    # Insert into dimDateTimeTable
    datetime_query = """
    INSERT INTO dimDateTimeTable (timestamp, hour, day, month, year)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (timestamp) DO NOTHING
    RETURNING datetime_id;
    """
    ts = datetime.fromtimestamp(current_data['pollution']['ts'])
    cursor.execute(datetime_query, (
        ts,
        ts.hour,
        ts.day,
        ts.month,
        ts.year
    ))
    datetime_id = cursor.fetchone()[0] if cursor.rowcount > 0 else None
    
    # Insert into dimMainPollutionTable
    pollution_query = """
    INSERT INTO dimMainPollutionTable (pollutant, aqius, aqicn)
    VALUES (%s, %s, %s)
    ON CONFLICT (pollutant) DO NOTHING
    RETURNING pollution_id;
    """
    cursor.execute(pollution_query, (
        pollution_data['mainus'],
        pollution_data['aqius'],
        pollution_data['aqicn']
    ))
    pollution_id = cursor.fetchone()[0] if cursor.rowcount > 0 else None
    
    # Insert into factairvisualtable
    fact_query = """
    INSERT INTO factairvisualtable (location_id, datetime_id, pollution_id, temperature, pressure, humidity, wind_speed)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (location_id, datetime_id) DO NOTHING;
    """
    cursor.execute(fact_query, (
        location_id,
        datetime_id,
        pollution_id,
        weather_data['tp'],
        weather_data['pr'],
        weather_data['hu'],
        weather_data['ws']
    ))
    
    conn.commit()
    cursor.close()
    conn.close()

with DAG(
    'airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch air quality data from AirVisual API and load to PostgreSQL',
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