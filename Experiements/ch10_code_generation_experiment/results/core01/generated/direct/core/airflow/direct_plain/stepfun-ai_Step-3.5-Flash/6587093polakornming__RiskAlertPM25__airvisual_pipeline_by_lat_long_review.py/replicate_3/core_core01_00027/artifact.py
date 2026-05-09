import json
import configparser
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.hooks.postgres_hook import PostgresHook


def get_airvisual_data_hourly(config_path, city, state, country, latitude, longitude, **kwargs):
    """
    Fetch hourly air-quality data from AirVisual API and persist as temporary JSON file.
    """
    config = configparser.ConfigParser()
    config.read(config_path)
    api_key = config.get('airvisual', 'api_key', fallback='')
    
    if not api_key:
        raise ValueError("API key not found in configuration file")
    
    import requests
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        'lat': latitude,
        'lon': longitude,
        'key': api_key
    }
    
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    
    tmp_file = '/opt/airflow/data/tmp_airvisual.json'
    with open(tmp_file, 'w') as f:
        json.dump(response.json(), f, indent=2)
    
    return tmp_file


def read_data_airvisual(tmp_file, **kwargs):
    """
    Read and validate the downloaded JSON data structure.
    """
    with open(tmp_file, 'r') as f:
        data = json.load(f)
    
    if data.get('status') != 'success':
        raise ValueError(f"API returned non-success status: {data.get('status')}")
    
    if 'data' not in data:
        raise ValueError("Missing 'data' key in API response")
    
    return data


def load_data_airvisual_to_postgresql(tmp_file, mapping_pollution_file, mapping_weather_file, **kwargs):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    with open(tmp_file, 'r') as f:
        airvisual_data = json.load(f)
    
    with open(mapping_pollution_file, 'r') as f:
        pollution_mapping = json.load(f)
    
    with open(mapping_weather_file, 'r') as f:
        weather_mapping = json.load(f)
    
    hook = PostgresHook(postgres_conn_id='postgres_conn')
    
    data = airvisual_data['data']
    current = data['current']
    pollution = current['pollution']
    weather = current['weather']
    coordinates = data['coordinates']
    
    dt = pollution['ts']
    aqius = pollution['aqius']
    mainus = pollution['mainus']
    weather_code = weather['ic']
    
    pollution_info = pollution_mapping.get(mainus, {'name': mainus, 'unit': 'unknown'})
    pollution_name = pollution_info['name']
    pollution_unit = pollution_info['unit']
    
    hook.run(
        """
        INSERT INTO dimMainPollutionTable (pollution_code, pollution_name, unit)
        VALUES (%s, %s, %s)
        ON CONFLICT (pollution_code) DO NOTHING
        """,
        (mainus, pollution_name, pollution_unit)
    )
    
    hook.run(
        """
        INSERT INTO dimDateTimeTable (datetime)
        VALUES (%s)
        ON CONFLICT (datetime) DO NOTHING
        """,
        (dt,)
    )
    
    hook.run(
        """
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (city, state, country) DO NOTHING
        """,
        (data['city'], data['state'], data['country'], 
         coordinates['latitude'], coordinates['longitude'])
    )
    
    hook.run(
        """
        INSERT INTO factairvisualtable (
            datetime, city, state, country, 
            pollution_code, value, weather_code
        )
        SELECT 
            d.datetime_id, l.location_id, p.pollution_id, 
            %s, %s
        FROM dimDateTimeTable d
        JOIN dimLocationTable l ON l.city = %s AND l.state = %s AND l.country = %s
        JOIN dimMainPollutionTable p ON p.pollution_code = %s
        ON CONFLICT DO NOTHING
        """,
        (aqius, weather_code,
         data['city'], data['state'], data['country'],
         mainus)
    )


default_args = {
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'airvisual_pipeline_lat_long_v1',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    start_date=days_ago(1),
    description='Fetch hourly air-quality data from AirVisual API and load into PostgreSQL'
) as dag:
    
    get_airvisual_data_hourly_task = PythonOperator(
        task_id='get_airvisual_data_hourly',
        python_callable=get_airvisual_data_hourly,
        op_kwargs={
            'config_path': 'config/config.conf',
            'city': 'Salaya',
            'state': 'Nakhon Pathom',
            'country': 'Thailand',
            'latitude': 13.79059242,
            'longitude': 100.32622308
        },
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    read_data_airvisual_task = PythonOperator(
        task_id='read_data_airvisual',
        python_callable=read_data_airvisual,
        op_kwargs={
            'tmp_file': '/opt/airflow/data/tmp_airvisual.json'
        },
    )
    
    load_data_airvisual_to_postgresql_task = PythonOperator(
        task_id='load_data_airvisual_to_postgresql',
        python_callable=load_data_airvisual_to_postgresql,
        op_kwargs={
            'tmp_file': '/opt/airflow/data/tmp_airvisual.json',
            'mapping_pollution_file': '/opt/airflow/config/mapping_main_pollution.json',
            'mapping_weather_file': '/opt/airflow/config/mapping_weather_code.json'
        },
    )
    
    get_airvisual_data_hourly_task >> read_data_airvisual_task >> load_data_airvisual_to_postgresql_task