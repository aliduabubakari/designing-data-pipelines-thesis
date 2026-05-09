import os
import json
import requests
import configparser
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Constants
CONFIG_PATH = 'config/config.conf'
TMP_JSON_PATH = '/opt/airflow/data/tmp_airvisual.json'
POLLUTION_MAPPING_PATH = '/opt/airflow/config/mapping_main_pollution.json'
WEATHER_MAPPING_PATH = '/opt/airflow/config/mapping_weather_code.json'
POSTGRES_CONN_ID = 'postgres_conn'

def get_airvisual_data_hourly(**kwargs):
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    # Load configuration
    config = configparser.ConfigParser()
    config.read(CONFIG_PATH)
    api_key = config.get('DEFAULT', 'api_key', fallback='your_default_api_key')

    # Parameters as specified in pipeline description
    params = {
        'city': 'Salaya',
        'state': 'Nakhon Pathom',
        'country': 'Thailand',
        'lat': '13.79059242',
        'lon': '100.32622308'
    }

    # AirVisual API endpoint for nearest city
    url = f"http://api.airvisual.com/v2/nearest_city?lat={params['lat']}&lon={params['lon']}&key={api_key}"
    
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()

    # Ensure directory exists
    os.makedirs(os.path.dirname(TMP_JSON_PATH), exist_ok=True)
    
    with open(TMP_JSON_PATH, 'w') as f:
        json.dump(data, f)

def read_data_airvisual(**kwargs):
    """
    Read and validate the downloaded JSON data structure.
    """
    if not os.path.exists(TMP_JSON_PATH):
        raise FileNotFoundError(f"Expected file {TMP_JSON_PATH} not found.")

    with open(TMP_JSON_PATH, 'r') as f:
        data = json.load(f)

    # Basic validation of the AirVisual API response structure
    if 'status' not in data or data['status'] != 'success':
        raise ValueError(f"API response status is not success: {data.get('status')}")
    
    if 'data' not in data:
        raise ValueError("API response missing 'data' field.")

    # Push to XCom for downstream tasks if needed, though the description says it reads the file
    return True

def load_data_airvisual_to_postgresql(**kwargs):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    # Load data and mappings
    with open(TMP_JSON_PATH, 'r') as f:
        api_data = json.load(f)
    
    with open(POLLUTION_MAPPING_PATH, 'r') as f:
        pollution_map = json.load(f)
        
    with open(WEATHER_MAPPING_PATH, 'r') as f:
        weather_map = json.load(f)

    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    try:
        # Extract core data
        data_payload = api_data['data']
        city_info = data_payload['city']
        current_pollution = data_payload['current']['pollution']
        current_weather = data_payload['current']['weather']

        # 1. dimLocationTable
        location_sql = """
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING;
        """
        cursor.execute(location_sql, (
            city_info['name'], city_info['state'], city_info['country'], 
            city_info['coordinates']['latitude'], city_info['coordinates']['longitude']
        ))

        # 2. dimDateTimeTable
        dt_now = datetime.now()
        dt_sql = "INSERT INTO dimDateTimeTable (timestamp) VALUES (%s) ON CONFLICT DO NOTHING;"
        cursor.execute(dt_sql, (dt_now,))

        # 3. dimMainPollutionTable
        # Use mapping file to normalize pollution data
        main_pollutant = current_pollution['main']['aqius']
        norm_pollutant = pollution_map.get(str(main_pollutant), "Unknown")
        poll_sql = "INSERT INTO dimMainPollutionTable (pollutant_value, normalized_label) VALUES (%s, %s) ON CONFLICT DO NOTHING;"
        cursor.execute(poll_sql, (main_pollutant, norm_pollutant))

        # 4. factairvisualtable
        # Combine dimensions and weather data
        fact_sql = """
            INSERT INTO factairvisualtable (location_id, datetime_id, pollution_id, temperature, humidity, wind)
            VALUES (
                (SELECT id FROM dimLocationTable WHERE city = %s LIMIT 1),
                (SELECT id FROM dimDateTimeTable WHERE timestamp = %s LIMIT 1),
                (SELECT id FROM dimMainPollutionTable WHERE pollutant_value = %s LIMIT 1),
                %s, %s, %s
            );
        """
        cursor.execute(fact_sql, (
            city_info['name'], 
            dt_now, 
            main_pollutant, 
            current_weather['tp'], 
            current_weather['hu'], 
            current_weather['ws']
        ))

        conn.commit()
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cursor.close()
        conn.close()

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    dag_id='airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API and load to PostgreSQL',
    schedule_interval=None,  # Unknown as per description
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