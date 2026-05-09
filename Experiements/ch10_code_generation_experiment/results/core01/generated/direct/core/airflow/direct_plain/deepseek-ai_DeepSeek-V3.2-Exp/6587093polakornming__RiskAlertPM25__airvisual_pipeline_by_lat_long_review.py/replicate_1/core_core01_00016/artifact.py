import json
import os
from datetime import datetime, timedelta
from typing import Any, Dict

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator


def get_api_key_from_config(config_path: str) -> str:
    """Read API key from configuration file."""
    try:
        with open(config_path, 'r') as f:
            for line in f:
                if line.startswith('API_KEY='):
                    return line.strip().split('=', 1)[1]
    except FileNotFoundError:
        raise AirflowException(f"Config file not found: {config_path}")
    raise AirflowException("API_KEY not found in config file")


def fetch_airvisual_data(
    city: str,
    state: str,
    country: str,
    latitude: float,
    longitude: float,
    api_key: str,
    output_path: str
) -> None:
    """Fetch data from AirVisual API and save to JSON file."""
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        'lat': latitude,
        'lon': longitude,
        'key': api_key
    }
    
    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        if data.get('status') != 'success':
            raise AirflowException(f"API returned non-success status: {data.get('status')}")
        
        # Add location metadata to the response
        data['request_metadata'] = {
            'city': city,
            'state': state,
            'country': country,
            'latitude': latitude,
            'longitude': longitude,
            'timestamp': datetime.utcnow().isoformat()
        }
        
        # Ensure directory exists
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        
        with open(output_path, 'w') as f:
            json.dump(data, f, indent=2)
            
    except requests.exceptions.RequestException as e:
        raise AirflowException(f"Failed to fetch data from AirVisual API: {e}")
    except json.JSONDecodeError as e:
        raise AirflowException(f"Invalid JSON response from API: {e}")


def validate_airvisual_data(input_path: str) -> Dict[str, Any]:
    """Validate the structure of AirVisual JSON data."""
    try:
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        # Check required fields
        required_fields = ['status', 'data']
        for field in required_fields:
            if field not in data:
                raise AirflowException(f"Missing required field: {field}")
        
        if data['status'] != 'success':
            raise AirflowException(f"Data status is not 'success': {data['status']}")
        
        # Validate data structure
        data_section = data['data']
        if 'city' not in data_section or 'current' not in data_section:
            raise AirflowException("Missing 'city' or 'current' in data section")
        
        current = data_section['current']
        if 'pollution' not in current or 'weather' not in current:
            raise AirflowException("Missing 'pollution' or 'weather' in current section")
        
        return data
        
    except FileNotFoundError:
        raise AirflowException(f"Input file not found: {input_path}")
    except json.JSONDecodeError as e:
        raise AirflowException(f"Invalid JSON in file: {e}")


def load_mapping_file(file_path: str) -> Dict[str, Any]:
    """Load a mapping JSON file."""
    try:
        with open(file_path, 'r') as f:
            return json.load(f)
    except FileNotFoundError:
        raise AirflowException(f"Mapping file not found: {file_path}")
    except json.JSONDecodeError as e:
        raise AirflowException(f"Invalid JSON in mapping file {file_path}: {e}")


def transform_and_load_data(
    data: Dict[str, Any],
    pollution_mapping_path: str,
    weather_mapping_path: str,
    postgres_conn_id: str = 'postgres_conn'
) -> None:
    """Transform and load data into PostgreSQL tables."""
    
    # Load mapping files
    pollution_mapping = load_mapping_file(pollution_mapping_path)
    weather_mapping = load_mapping_file(weather_mapping_path)
    
    # Extract data
    data_section = data['data']
    city_data = data_section['city']
    current = data_section['current']
    pollution = current['pollution']
    weather = current['weather']
    
    # Get timestamp from data or use current time
    ts_str = pollution.get('ts') or weather.get('ts') or datetime.utcnow().isoformat()
    ts = datetime.fromisoformat(ts_str.replace('Z', '+00:00'))
    
    # Prepare dimension data
    location_data = {
        'city': city_data.get('city', 'Unknown'),
        'state': city_data.get('state', 'Unknown'),
        'country': city_data.get('country', 'Unknown'),
        'latitude': city_data.get('location', {}).get('coordinates', [0, 0])[1],
        'longitude': city_data.get('location', {}).get('coordinates', [0, 0])[0]
    }
    
    # Apply mappings
    pollution_aqius = pollution.get('aqius', 0)
    pollution_main = pollution.get('mainus', 'Unknown')
    mapped_pollution = pollution_mapping.get(str(pollution_aqius), {
        'category': 'Unknown',
        'health_implications': 'Unknown',
        'caution': 'Unknown'
    })
    
    weather_code = weather.get('ic', 'Unknown')
    mapped_weather = weather_mapping.get(weather_code, {
        'description': 'Unknown',
        'icon': 'Unknown'
    })
    
    # Connect to PostgreSQL
    pg_hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    
    try:
        # Insert dimDateTimeTable
        cursor.execute("""
            INSERT INTO dimDateTimeTable (timestamp, year, month, day, hour, minute, second)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (timestamp) DO NOTHING
            RETURNING datetime_id
        """, (
            ts,
            ts.year,
            ts.month,
            ts.day,
            ts.hour,
            ts.minute,
            ts.second
        ))
        
        datetime_result = cursor.fetchone()
        if datetime_result:
            datetime_id = datetime_result[0]
        else:
            cursor.execute("SELECT datetime_id FROM dimDateTimeTable WHERE timestamp = %s", (ts,))
            datetime_id = cursor.fetchone()[0]
        
        # Insert dimLocationTable
        cursor.execute("""
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (city, state, country) DO NOTHING
            RETURNING location_id
        """, (
            location_data['city'],
            location_data['state'],
            location_data['country'],
            location_data['latitude'],
            location_data['longitude']
        ))
        
        location_result = cursor.fetchone()
        if location_result:
            location_id = location_result[0]
        else:
            cursor.execute("""
                SELECT location_id FROM dimLocationTable 
                WHERE city = %s AND state = %s AND country = %s
            """, (
                location_data['city'],
                location_data['state'],
                location_data['country']
            ))
            location_id = cursor.fetchone()[0]
        
        # Insert dimMainPollutionTable
        cursor.execute("""
            INSERT INTO dimMainPollutionTable (pollution_main, aqius, category, health_implications, caution)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (pollution_main, aqius) DO NOTHING
            RETURNING pollution_id
        """, (
            pollution_main,
            pollution_aqius,
            mapped_pollution['category'],
            mapped_pollution['health_implications'],
            mapped_pollution['caution']
        ))
        
        pollution_result = cursor.fetchone()
        if pollution_result:
            pollution_id = pollution_result[0]
        else:
            cursor.execute("""
                SELECT pollution_id FROM dimMainPollutionTable 
                WHERE pollution_main = %s AND aqius = %s
            """, (pollution_main, pollution_aqius))
            pollution_id = cursor.fetchone()[0]
        
        # Insert factairvisualtable
        cursor.execute("""
            INSERT INTO factairvisualtable (
                datetime_id, location_id, pollution_id,
                temperature, pressure, humidity, wind_speed, wind_direction,
                weather_code, weather_description, weather_icon,
                aqius, aqicn
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime_id, location_id) DO NOTHING
        """, (
            datetime_id,
            location_id,
            pollution_id,
            weather.get('tp'),
            weather.get('pr'),
            weather.get('hu'),
            weather.get('ws'),
            weather.get('wd'),
            weather_code,
            mapped_weather['description'],
            mapped_weather['icon'],
            pollution_aqius,
            pollution.get('aqicn', 0)
        ))
        
        conn.commit()
        
    except Exception as e:
        conn.rollback()
        raise AirflowException(f"Database operation failed: {e}")
    finally:
        cursor.close()
        conn.close()


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='airvisual_pipeline_lat_long_v1',
    default_args=default_args,
    description='Fetch hourly air-quality data from AirVisual API and load to PostgreSQL',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['environmental_monitoring', 'air_quality'],
) as dag:
    
    @task(task_id='get_airvisual_data_hourly', retries=2, retry_delay=timedelta(minutes=5))
    def get_airvisual_data_hourly_task(**kwargs):
        """Fetch data from AirVisual API and save to temporary JSON file."""
        config_path = 'config/config.conf'
        output_path = '/opt/airflow/data/tmp_airvisual.json'
        
        api_key = get_api_key_from_config(config_path)
        
        fetch_airvisual_data(
            city='Salaya',
            state='Nakhon Pathom',
            country='Thailand',
            latitude=13.79059242,
            longitude=100.32622308,
            api_key=api_key,
            output_path=output_path
        )
        
        return output_path
    
    @task(task_id='read_data_airvisual')
    def read_data_airvisual_task(**kwargs):
        """Read and validate the downloaded JSON data."""
        ti = kwargs['ti']
        output_path = ti.xcom_pull(task_ids='get_airvisual_data_hourly')
        
        validated_data = validate_airvisual_data(output_path)
        return validated_data
    
    @task(task_id='load_data_airvisual_to_postgresql')
    def load_data_airvisual_to_postgresql_task(**kwargs):
        """Transform and load data into PostgreSQL tables."""
        ti = kwargs['ti']
        validated_data = ti.xcom_pull(task_ids='read_data_airvisual')
        
        transform_and_load_data(
            data=validated_data,
            pollution_mapping_path='/opt/airflow/config/mapping_main_pollution.json',
            weather_mapping_path='/opt/airflow/config/mapping_weather_code.json',
            postgres_conn_id='postgres_conn'
        )
        
        return "Data loaded successfully"
    
    # Define task dependencies
    get_airvisual_data_hourly_task_instance = get_airvisual_data_hourly_task()
    read_data_airvisual_task_instance = read_data_airvisual_task()
    load_data_airvisual_to_postgresql_task_instance = load_data_airvisual_to_postgresql_task()
    
    get_airvisual_data_hourly_task_instance >> read_data_airvisual_task_instance >> load_data_airvisual_to_postgresql_task_instance