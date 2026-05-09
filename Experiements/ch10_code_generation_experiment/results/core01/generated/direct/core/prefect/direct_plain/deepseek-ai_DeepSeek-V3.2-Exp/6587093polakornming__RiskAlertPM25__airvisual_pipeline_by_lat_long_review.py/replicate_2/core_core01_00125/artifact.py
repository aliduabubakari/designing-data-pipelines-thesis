import json
import os
import time
from datetime import datetime
from typing import Dict, Any, Optional

import requests
import psycopg2
from psycopg2.extras import RealDictCursor
from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.context import get_run_context


@task(
    retries=2,
    retry_delay_seconds=300,
    cache_key_fn=task_input_hash,
    cache_expiration=3600
)
def get_airvisual_data_hourly(
    config_path: str = "config/config.conf",
    output_path: str = "/opt/airflow/data/tmp_airvisual.json"
) -> str:
    """
    Fetch hourly air-quality data from AirVisual API and save as JSON file.
    """
    try:
        with open(config_path, 'r') as f:
            config_content = f.read()
    except FileNotFoundError:
        raise ValueError(f"Configuration file not found at {config_path}")
    
    api_key = None
    for line in config_content.split('\n'):
        if 'api_key' in line.lower() or 'apikey' in line.lower():
            parts = line.split('=')
            if len(parts) > 1:
                api_key = parts[1].strip()
                break
    
    if not api_key:
        raise ValueError("API key not found in configuration file")
    
    params = {
        'lat': 13.79059242,
        'lon': 100.32622308,
        'key': api_key
    }
    
    url = "http://api.airvisual.com/v2/nearest_city"
    
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    
    data = response.json()
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(data, f, indent=2)
    
    return output_path


@task
def read_data_airvisual(
    json_file_path: str
) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.
    """
    try:
        with open(json_file_path, 'r') as f:
            data = json.load(f)
    except FileNotFoundError:
        raise ValueError(f"JSON file not found at {json_file_path}")
    except json.JSONDecodeError:
        raise ValueError(f"Invalid JSON format in {json_file_path}")
    
    required_keys = ['status', 'data']
    if not all(key in data for key in required_keys):
        raise ValueError(f"Missing required keys in JSON data. Expected: {required_keys}")
    
    if data['status'] != 'success':
        raise ValueError(f"API returned non-success status: {data['status']}")
    
    data_required = ['city', 'state', 'country', 'location', 'current']
    if not all(key in data['data'] for key in data_required):
        raise ValueError(f"Missing required data keys. Expected: {data_required}")
    
    return data


@task
def load_mapping_file(file_path: str) -> Dict[str, Any]:
    """
    Load a mapping configuration file.
    """
    try:
        with open(file_path, 'r') as f:
            return json.load(f)
    except FileNotFoundError:
        raise ValueError(f"Mapping file not found at {file_path}")
    except json.JSONDecodeError:
        raise ValueError(f"Invalid JSON format in {file_path}")


@task
def create_postgres_connection() -> psycopg2.extensions.connection:
    """
    Create a PostgreSQL connection.
    In production, use Prefect blocks for credential management.
    """
    try:
        conn = psycopg2.connect(
            host="localhost",
            database="airquality",
            user="postgres",
            password="postgres",
            port=5432
        )
        return conn
    except psycopg2.Error as e:
        raise ConnectionError(f"Failed to connect to PostgreSQL: {e}")


@task
def transform_location_data(
    validated_data: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Transform location data for dimension table.
    """
    data = validated_data['data']
    location = data.get('location', {})
    
    return {
        'city': data.get('city', 'Unknown'),
        'state': data.get('state', 'Unknown'),
        'country': data.get('country', 'Unknown'),
        'latitude': location.get('coordinates', [])[1] if location.get('coordinates') else None,
        'longitude': location.get('coordinates', [])[0] if location.get('coordinates') else None
    }


@task
def transform_datetime_data(
    validated_data: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Transform datetime data for dimension table.
    """
    data = validated_data['data']
    current = data.get('current', {})
    weather = current.get('weather', {})
    
    ts_str = weather.get('ts', '')
    if ts_str:
        try:
            ts_dt = datetime.fromisoformat(ts_str.replace('Z', '+00:00'))
        except ValueError:
            ts_dt = datetime.now()
    else:
        ts_dt = datetime.now()
    
    return {
        'timestamp': ts_dt,
        'year': ts_dt.year,
        'month': ts_dt.month,
        'day': ts_dt.day,
        'hour': ts_dt.hour,
        'minute': ts_dt.minute,
        'second': ts_dt.second,
        'day_of_week': ts_dt.weekday(),
        'is_weekend': ts_dt.weekday() >= 5
    }


@task
def transform_pollution_data(
    validated_data: Dict[str, Any],
    pollution_mapping: Dict[str, Any],
    weather_mapping: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Transform pollution and weather data for fact and dimension tables.
    """
    data = validated_data['data']
    current = data.get('current', {})
    pollution = current.get('pollution', {})
    weather = current.get('weather', {})
    
    aqius = pollution.get('aqius', 0)
    mainus = pollution.get('mainus', '')
    
    pollution_level = pollution_mapping.get(str(aqius), {}).get('level', 'Unknown')
    pollution_description = pollution_mapping.get(str(aqius), {}).get('description', 'Unknown')
    
    weather_code = weather.get('ic', '')
    weather_description = weather_mapping.get(weather_code, {}).get('description', 'Unknown')
    
    return {
        'aqius': aqius,
        'mainus': mainus,
        'pollution_level': pollution_level,
        'pollution_description': pollution_description,
        'temperature': weather.get('tp', 0),
        'pressure': weather.get('pr', 0),
        'humidity': weather.get('hu', 0),
        'wind_speed': weather.get('ws', 0),
        'wind_direction': weather.get('wd', 0),
        'weather_code': weather_code,
        'weather_description': weather_description
    }


@task
def check_duplicate_location(
    conn: psycopg2.extensions.connection,
    location_data: Dict[str, Any]
) -> Optional[int]:
    """
    Check if location already exists in database to avoid duplicates.
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        query = """
        SELECT location_id FROM dimLocationTable 
        WHERE city = %s AND state = %s AND country = %s
        AND latitude = %s AND longitude = %s
        """
        cur.execute(query, (
            location_data['city'],
            location_data['state'],
            location_data['country'],
            location_data['latitude'],
            location_data['longitude']
        ))
        result = cur.fetchone()
        return result['location_id'] if result else None


@task
def insert_location_dimension(
    conn: psycopg2.extensions.connection,
    location_data: Dict[str, Any]
) -> int:
    """
    Insert location data into dimension table.
    """
    with conn.cursor() as cur:
        query = """
        INSERT INTO dimLocationTable 
        (city, state, country, latitude, longitude, created_at)
        VALUES (%s, %s, %s, %s, %s, NOW())
        RETURNING location_id
        """
        cur.execute(query, (
            location_data['city'],
            location_data['state'],
            location_data['country'],
            location_data['latitude'],
            location_data['longitude']
        ))
        location_id = cur.fetchone()[0]
        conn.commit()
        return location_id


@task
def check_duplicate_datetime(
    conn: psycopg2.extensions.connection,
    datetime_data: Dict[str, Any]
) -> Optional[int]:
    """
    Check if datetime already exists in database to avoid duplicates.
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        query = """
        SELECT datetime_id FROM dimDateTimeTable 
        WHERE timestamp = %s
        """
        cur.execute(query, (datetime_data['timestamp'],))
        result = cur.fetchone()
        return result['datetime_id'] if result else None


@task
def insert_datetime_dimension(
    conn: psycopg2.extensions.connection,
    datetime_data: Dict[str, Any]
) -> int:
    """
    Insert datetime data into dimension table.
    """
    with conn.cursor() as cur:
        query = """
        INSERT INTO dimDateTimeTable 
        (timestamp, year, month, day, hour, minute, second, day_of_week, is_weekend, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
        RETURNING datetime_id
        """
        cur.execute(query, (
            datetime_data['timestamp'],
            datetime_data['year'],
            datetime_data['month'],
            datetime_data['day'],
            datetime_data['hour'],
            datetime_data['minute'],
            datetime_data['second'],
            datetime_data['day_of_week'],
            datetime_data['is_weekend']
        ))
        datetime_id = cur.fetchone()[0]
        conn.commit()
        return datetime_id


@task
def check_duplicate_pollution(
    conn: psycopg2.extensions.connection,
    pollution_data: Dict[str, Any]
) -> Optional[int]:
    """
    Check if pollution data already exists in database to avoid duplicates.
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        query = """
        SELECT pollution_id FROM dimMainPollutionTable 
        WHERE aqius = %s AND mainus = %s AND pollution_level = %s
        """
        cur.execute(query, (
            pollution_data['aqius'],
            pollution_data['mainus'],
            pollution_data['pollution_level']
        ))
        result = cur.fetchone()
        return result['pollution_id'] if result else None


@task
def insert_pollution_dimension(
    conn: psycopg2.extensions.connection,
    pollution_data: Dict[str, Any]
) -> int:
    """
    Insert pollution data into dimension table.
    """
    with conn.cursor() as cur:
        query = """
        INSERT INTO dimMainPollutionTable 
        (aqius, mainus, pollution_level, pollution_description, created_at)
        VALUES (%s, %s, %s, %s, NOW())
        RETURNING pollution_id
        """
        cur.execute(query, (
            pollution_data['aqius'],
            pollution_data['mainus'],
            pollution_data['pollution_level'],
            pollution_data['pollution_description']
        ))
        pollution_id = cur.fetchone()[0]
        conn.commit()
        return pollution_id


@task
def check_duplicate_fact(
    conn: psycopg2.extensions.connection,
    location_id: int,
    datetime_id: int,
    pollution_id: int
) -> bool:
    """
    Check if fact record already exists to avoid duplicates.
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        query = """
        SELECT 1 FROM factairvisualtable 
        WHERE location_id = %s AND datetime_id = %s AND pollution_id = %s
        """
        cur.execute(query, (location_id, datetime_id, pollution_id))
        result = cur.fetchone()
        return result is not None


@task
def insert_fact_data(
    conn: psycopg2.extensions.connection,
    location_id: int,
    datetime_id: int,
    pollution_id: int,
    pollution_data: Dict[str, Any],
    weather_data: Dict[str, Any]
) -> int:
    """
    Insert fact data into fact table.
    """
    with conn.cursor() as cur:
        query = """
        INSERT INTO factairvisualtable 
        (location_id, datetime_id, pollution_id, temperature, pressure, humidity, 
         wind_speed, wind_direction, weather_code, weather_description, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
        RETURNING fact_id
        """
        cur.execute(query, (
            location_id,
            datetime_id,
            pollution_id,
            pollution_data['temperature'],
            pollution_data['pressure'],
            pollution_data['humidity'],
            pollution_data['wind_speed'],
            pollution_data['wind_direction'],
            weather_data['weather_code'],
            weather_data['weather_description']
        ))
        fact_id = cur.fetchone()[0]
        conn.commit()
        return fact_id


@task
def load_data_airvisual_to_postgresql(
    json_file_path: str,
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json",
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json"
) -> Dict[str, int]:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    validated_data = read_data_airvisual(json_file_path)
    
    pollution_mapping = load_mapping_file(pollution_mapping_path)
    weather_mapping = load_mapping_file(weather_mapping_path)
    
    conn = create_postgres_connection()
    
    try:
        location_data = transform_location_data(validated_data)
        datetime_data = transform_datetime_data(validated_data)
        pollution_weather_data = transform_pollution_data(
            validated_data, pollution_mapping, weather_mapping
        )
        
        location_id = check_duplicate_location(conn, location_data)
        if location_id is None:
            location_id = insert_location_dimension(conn, location_data)
        
        datetime_id = check_duplicate_datetime(conn, datetime_data)
        if datetime_id is None:
            datetime_id = insert_datetime_dimension(conn, datetime_data)
        
        pollution_id = check_duplicate_pollution(conn, pollution_weather_data)
        if pollution_id is None:
            pollution_id = insert_pollution_dimension(conn, pollution_weather_data)
        
        is_duplicate = check_duplicate_fact(conn, location_id, datetime_id, pollution_id)
        
        if not is_duplicate:
            fact_id = insert_fact_data(
                conn, location_id, datetime_id, pollution_id,
                pollution_weather_data, pollution_weather_data
            )
        else:
            fact_id = None
        
        return {
            'location_id': location_id,
            'datetime_id': datetime_id,
            'pollution_id': pollution_id,
            'fact_id': fact_id,
            'is_duplicate': is_duplicate
        }
        
    finally:
        conn.close()


@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """
    Main flow: Fetch hourly air-quality data from AirVisual API,
    validate JSON payload, and load transformed facts and dimensions into PostgreSQL.
    """
    print("Starting AirVisual Lat/Long Review Pipeline")
    
    json_file_path = get_airvisual_data_hourly.submit()
    
    load_result = load_data_airvisual_to_postgresql.submit(
        json_file_path.result()
    )
    
    result = load_result.result()
    
    if result['is_duplicate']:
        print("Data already exists in database. No new fact record inserted.")
    else:
        print(f"Successfully loaded data with fact_id: {result['fact_id']}")
    
    print("Pipeline completed successfully")
    return result


if __name__ == "__main__":
    # Schedule deployment would be configured here
    # Example: flow.serve(name="airvisual-hourly", cron="0 * * * *")
    airvisual_pipeline_lat_long_v1()