import json
import os
import requests
import configparser
from datetime import datetime
from dagster import op, job, resource, RetryPolicy, Field, String
import psycopg2
from psycopg2.extras import execute_values


# Resource for AirVisual API configuration
@resource(config_schema={
    'config_path': Field(String, default_value='config/config.conf', description='Path to AirVisual config file')
})
def airvisual_config(context):
    config_path = context.resource_config['config_path']
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Config file not found at {config_path}")
    
    config = configparser.ConfigParser()
    config.read(config_path)
    
    if 'airvisual' not in config:
        raise ValueError("Missing [airvisual] section in config file")
    
    api_key = config.get('airvisual', 'api_key', fallback=None)
    if not api_key:
        raise ValueError("API key not found in config file under [airvisual] section")
    
    return {'api_key': api_key}


# Resource for PostgreSQL connection
@resource(config_schema={
    'conn_string': Field(String, description='PostgreSQL connection string')
})
def postgres_conn(context):
    conn_string = context.resource_config['conn_string']
    try:
        conn = psycopg2.connect(conn_string)
        yield conn
    except Exception as e:
        raise Exception(f"Failed to connect to PostgreSQL: {e}")
    finally:
        if 'conn' in locals():
            conn.close()


@op(required_resource_keys={'airvisual_config'}, retry_policy=RetryPolicy(max_retries=2, delay=300))
def get_airvisual_data_hourly(context) -> str:
    """
    Fetch hourly air-quality data from AirVisual API and persist as temporary JSON file.
    """
    config = context.resources.airvisual_config
    api_key = config['api_key']
    
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        'city': 'Salaya',
        'state': 'Nakhon Pathom',
        'country': 'Thailand',
        'lat': '13.79059242',
        'lon': '100.32622308',
        'key': api_key
    }
    
    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
    except requests.RequestException as e:
        raise Exception(f"AirVisual API request failed: {e}")
    
    # Ensure directory exists
    temp_dir = '/opt/airflow/data'
    os.makedirs(temp_dir, exist_ok=True)
    temp_file_path = '/opt/airflow/data/tmp_airvisual.json'
    
    try:
        with open(temp_file_path, 'w') as f:
            json.dump(response.json(), f, indent=2)
    except IOError as e:
        raise Exception(f"Failed to write temporary file: {e}")
    
    return temp_file_path


@op
def read_data_airvisual(context, temp_file_path: str) -> dict:
    """
    Read and validate the downloaded JSON data structure.
    """
    if not os.path.exists(temp_file_path):
        raise FileNotFoundError(f"Temporary file not found: {temp_file_path}")
    
    try:
        with open(temp_file_path, 'r') as f:
            data = json.load(f)
    except json.JSONDecodeError as e:
        raise Exception(f"Invalid JSON in temporary file: {e}")
    
    # Basic validation - check for expected top-level structure
    if 'data' not in data:
        raise ValueError("Missing 'data' key in AirVisual response")
    
    return data


@op(required_resource_keys={'postgres_conn'})
def load_data_airvisual_to_postgresql(context, validated_airvisual_data: dict):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    conn = context.resources.postgres_conn
    cursor = conn.cursor()
    
    # Load mapping files
    mapping_files = {
        'pollution': '/opt/airflow/config/mapping_main_pollution.json',
        'weather': '/opt/airflow/config/mapping_weather_code.json'
    }
    
    mappings = {}
    for name, path in mapping_files.items():
        if not os.path.exists(path):
            raise FileNotFoundError(f"Mapping file not found: {path}")
        try:
            with open(path, 'r') as f:
                mappings[name] = json.load(f)
        except json.JSONDecodeError as e:
            raise Exception(f"Invalid JSON in mapping file {path}: {e}")
    
    pollution_mapping = mappings['pollution']
    weather_mapping = mappings['weather']
    
    # Extract data from AirVisual response
    data = validated_airvisual_data.get('data', {})
    city = data.get('city', '')
    state = data.get('state', '')
    country = data.get('country', '')
    coordinates = data.get('coordinates', {})
    latitude = coordinates.get('latitude')
    longitude = coordinates.get('longitude')
    current = data.get('current', {})
    pollution_list = current.get('pollution', [])
    weather = current.get('weather', {})
    
    # Validate required fields
    if not all([city, state, country, latitude, longitude]):
        raise ValueError("Missing required location fields in AirVisual data")
    
    # 1. Load/update dimLocationTable
    cursor.execute("""
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (city, state, country) 
        DO UPDATE SET latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude
        RETURNING id
    """, (city, state, country, latitude, longitude))
    location_id = cursor.fetchone()[0]
    
    # 2. Load/update dimDateTimeTable
    timestamp = weather.get('ts')
    if not timestamp:
        raise ValueError("Missing timestamp in weather data")
    
    try:
        dt = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
        date_value = dt.date()
        time_value = dt.time()
    except ValueError as e:
        raise Exception(f"Invalid timestamp format: {e}")
    
    cursor.execute("""
        INSERT INTO dimDateTimeTable (date, time)
        VALUES (%s, %s)
        ON CONFLICT (date, time) DO NOTHING
        RETURNING id
    """, (date_value, time_value))
    datetime_id = cursor.fetchone()[0]
    if not datetime_id:
        # If conflict occurred, fetch existing ID
        cursor.execute("""
            SELECT id FROM dimDateTimeTable WHERE date = %s AND time = %s
        """, (date_value, time_value))
        datetime_id = cursor.fetchone()[0]
    
    # 3. Process pollution data and load fact table
    for pollution in pollution_list:
        main_pollution = pollution.get('mainus', '')
        aqi_value = pollution.get('aqius')
        
        if not main_pollution or aqi_value is None:
            continue
        
        # Map pollution type
        pollution_type = pollution_mapping.get(main_pollution, main_pollution)
        
        # Load/update dimMainPollutionTable
        cursor.execute("""
            INSERT INTO dimMainPollutionTable (pollution_type, mapping_code)
            VALUES (%s, %s)
            ON CONFLICT (pollution_type) DO UPDATE 
            SET mapping_code = EXCLUDED.mapping_code
            RETURNING id
        """, (pollution_type, main_pollution))
        pollution_id = cursor.fetchone()[0]
        
        # Map weather code
        weather_icon = weather.get('ic', '')
        weather_code = weather_mapping.get(weather_icon, weather_icon)
        
        # Insert into factairvisualtable with duplicate check
        cursor.execute("""
            INSERT INTO factairvisualtable 
            (datetime_id, location_id, pollution_id, value, weather_code)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (datetime_id, location_id, pollution_id) DO NOTHING
        """, (datetime_id, location_id, pollution_id, aqi_value, weather_code))
    
    conn.commit()
    cursor.close()


@job(resource_defs={
    'airvisual_config': airvisual_config,
    'postgres_conn': postgres_conn
})
def airvisual_pipeline_lat_long_v1():
    """
    AirVisual Lat/Long Review Pipeline
    Fetches hourly air-quality data, validates, and loads into PostgreSQL.
    """
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated_data)


if __name__ == '__main__':
    # Example execution with minimal config
    # In production, provide actual resource configs via run_config
    run_config = {
        'resources': {
            'airvisual_config': {
                'config': {
                    'config_path': 'config/config.conf'
                }
            },
            'postgres_conn': {
                'config': {
                    'conn_string': os.getenv('POSTGRES_CONN_STRING', '')
                }
            }
        }
    }
    
    # Check for required environment/config
    if not run_config['resources']['postgres_conn']['config']['conn_string']:
        print("Warning: POSTGRES_CONN_STRING environment variable not set.")
        print("Pipeline requires PostgreSQL connection string to execute.")
    else:
        airvisual_pipeline_lat_long_v1.execute_in_process(run_config=run_config)