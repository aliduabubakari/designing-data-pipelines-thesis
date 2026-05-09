from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
from datetime import timedelta
import json
import os
import requests
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

def get_airvisual_data_hourly(**context):
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    Reads configuration from config/config.conf (expected JSON format).
    """
    config_path = 'config/config.conf'
    with open(config_path, 'r') as f:
        config = json.load(f)
    
    api_key = config.get('api_key')
    city = config.get('CITY', 'Salaya')
    state = config.get('STATE', 'Nakhon Pathom')
    country = config.get('COUNTRY', 'Thailand')
    latitude = config.get('LATITUDE', 13.79059242)
    longitude = config.get('LONGITUDE', 100.32622308)

    url = 'http://api.airvisual.com/v2/nearest_city'
    params = {
        'key': api_key,
        'city': city,
        'state': state,
        'country': country,
        'lat': latitude,
        'lon': longitude
    }
    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()

    output_path = '/opt/airflow/data/tmp_airvisual.json'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(data, f)

def read_data_airvisual(**context):
    """
    Read and validate the downloaded JSON data structure.
    Pushes validated data to XCom for downstream tasks.
    """
    input_path = '/opt/airflow/data/tmp_airvisual.json'
    with open(input_path, 'r') as f:
        data = json.load(f)

    if 'data' not in data:
        raise ValueError("Invalid AirVisual data: missing 'data' key")

    context['ti'].xcom_push(key='validated_airvisual_data', value=data)

def load_data_airvisual_to_postgresql(**context):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    Reads mapping files for normalization and implements duplicate checks.
    """
    input_path = '/opt/airflow/data/tmp_airvisual.json'
    with open(input_path, 'r') as f:
        data = json.load(f)

    pollution_mapping_path = '/opt/airflow/config/mapping_main_pollution.json'
    with open(pollution_mapping_path, 'r') as f:
        pollution_mapping = json.load(f)

    weather_mapping_path = '/opt/airflow/config/mapping_weather_code.json'
    with open(weather_mapping_path, 'r') as f:
        weather_mapping = json.load(f)

    city_data = data.get('data', {})
    hook = PostgresHook(postgres_conn_id='postgres_conn')
    conn = hook.get_conn()
    cur = conn.cursor()

    # Load dimLocationTable
    location_values = (
        city_data.get('city', 'Salaya'),
        city_data.get('state', 'Nakhon Pathom'),
        city_data.get('country', 'Thailand'),
        city_data.get('coordinates', {}).get('latitude', 13.79059242),
        city_data.get('coordinates', {}).get('longitude', 100.32622308)
    )
    cur.execute("""
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (city, state, country) DO NOTHING
    """, location_values)

    cur.execute("""
        SELECT location_id FROM dimLocationTable 
        WHERE city = %s AND state = %s AND country = %s
    """, (location_values[0], location_values[1], location_values[2]))
    location_id = cur.fetchone()[0]

    # Load dimDateTimeTable
    timestamp = city_data.get('timestamp')
    if timestamp:
        cur.execute("""
            INSERT INTO dimDateTimeTable (timestamp, year, month, day, hour, minute, second)
            VALUES (TIMESTAMP %s, EXTRACT(YEAR FROM TIMESTAMP %s), EXTRACT(MONTH FROM TIMESTAMP %s), 
                    EXTRACT(DAY FROM TIMESTAMP %s), EXTRACT(HOUR FROM TIMESTAMP %s), 
                    EXTRACT(MINUTE FROM TIMESTAMP %s), EXTRACT(SECOND FROM TIMESTAMP %s))
            ON CONFLICT (timestamp) DO NOTHING
        """, (timestamp,)*7)
    else:
        now = datetime.now()
        cur.execute("""
            INSERT INTO dimDateTimeTable (timestamp, year, month, day, hour, minute, second)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (timestamp) DO NOTHING
        """, (now, now.year, now.month, now.day, now.hour, now.minute, now.second))

    cur.execute("""
        SELECT datetime_id FROM dimDateTimeTable 
        WHERE timestamp = %s
    """, (timestamp if timestamp else now,))
    datetime_id = cur.fetchone()[0]

    # Load dimMainPollutionTable and factairvisualtable
    pollution_data = city_data.get('pollution', {})
    if pollution_data:
        main_pollution_key = max(pollution_data, key=pollution_data.get)
        main_pollution_value = pollution_data[main_pollution_key]
        main_pollution_code = pollution_mapping.get(main_pollution_key, 0)
    else:
        main_pollution_key = 'unknown'
        main_pollution_value = None
        main_pollution_code = 0

    cur.execute("""
        INSERT INTO dimMainPollutionTable (pollution_code, pollution_name)
        VALUES (%s, %s)
        ON CONFLICT (pollution_code) DO NOTHING
    """, (main_pollution_code, main_pollution_key))

    cur.execute("""
        SELECT main_pollution_id FROM dimMainPollutionTable 
        WHERE pollution_code = %s
    """, (main_pollution_code,))
    main_pollution_id = cur.fetchone()[0]

    cur.execute("""
        INSERT INTO factairvisualtable (datetime_id, location_id, main_pollution_id, pollution_value)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (datetime_id, location_id, main_pollution_id) DO NOTHING
    """, (datetime_id, location_id, main_pollution_id, main_pollution_value))

    conn.commit()
    cur.close()
    conn.close()

with DAG(
    'airvisual_pipeline_lat_long_v1',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    start_date=days_ago(1),
    tags=['airvisual', 'environmental_monitoring']
) as dag:

    t1 = PythonOperator(
        task_id='get_airvisual_data_hourly',
        python_callable=get_airvisual_data_hourly,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    t2 = PythonOperator(
        task_id='read_data_airvisual',
        python_callable=read_data_airvisual,
    )

    t3 = PythonOperator(
        task_id='load_data_airvisual_to_postgresql',
        python_callable=load_data_airvisual_to_postgresql,
    )

    t1 >> t2 >> t3