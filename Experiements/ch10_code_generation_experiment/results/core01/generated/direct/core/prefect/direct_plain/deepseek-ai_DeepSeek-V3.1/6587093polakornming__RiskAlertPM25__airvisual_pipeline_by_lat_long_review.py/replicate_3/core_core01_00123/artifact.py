from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import datetime, timedelta
import requests
import json
import os
from typing import Dict, Any
import psycopg2
from psycopg2.extras import execute_values

@task(retries=2, retry_delay_seconds=300, cache_key_fn=task_input_hash)
def get_airvisual_data_hourly() -> str:
    """Fetch hourly air-quality data from AirVisual API and save as JSON file."""
    # Read configuration from config file
    config_path = "config/config.conf"
    with open(config_path, 'r') as config_file:
        config = json.load(config_file)
    
    api_key = config.get('api_key')
    if not api_key:
        raise ValueError("API key not found in config file")
    
    # API parameters
    params = {
        'lat': '13.79059242',
        'lon': '100.32622308',
        'key': api_key
    }
    
    # Make API request
    api_url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(api_url, params=params)
    response.raise_for_status()
    
    # Save response to temporary file
    temp_file_path = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(temp_file_path), exist_ok=True)
    
    with open(temp_file_path, 'w') as temp_file:
        json.dump(response.json(), temp_file)
    
    return temp_file_path

@task
def read_data_airvisual(temp_file_path: str) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    with open(temp_file_path, 'r') as file:
        data = json.load(file)
    
    # Basic validation
    if not data.get('status') == 'success':
        raise ValueError("API response status is not success")
    
    if 'data' not in data:
        raise ValueError("Missing 'data' field in API response")
    
    return data

@task
def load_data_airvisual_to_postgresql(airvisual_data: Dict[str, Any]) -> None:
    """Transform validated air-quality data and load into PostgreSQL tables."""
    # Load mapping files
    pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"
    
    with open(pollution_mapping_path, 'r') as f:
        pollution_mapping = json.load(f)
    
    with open(weather_mapping_path, 'r') as f:
        weather_mapping = json.load(f)
    
    # Extract data from API response
    current_data = airvisual_data['data']['current']
    pollution_data = current_data['pollution']
    weather_data = current_data['weather']
    location_data = airvisual_data['data']['location']
    
    # Database connection - in production, use Prefect secrets or blocks
    conn = psycopg2.connect(
        host="localhost",
        database="airquality",
        user="postgres",
        password="password"  # Should be handled via Prefect secrets
    )
    
    try:
        with conn.cursor() as cur:
            # Load dimDateTimeTable
            ts = datetime.fromtimestamp(weather_data['ts'])
            cur.execute("""
                INSERT INTO dimDateTimeTable (timestamp, hour, day, month, year)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
            """, (ts, ts.hour, ts.day, ts.month, ts.year))
            
            # Load dimLocationTable
            cur.execute("""
                INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
            """, (location_data['city'], location_data['state'], 
                 location_data['country'], location_data['coordinates'][1], 
                 location_data['coordinates'][0]))
            
            # Load dimMainPollutionTable
            pollution_level = pollution_mapping.get(str(pollution_data['aqius']), "Unknown")
            cur.execute("""
                INSERT INTO dimMainPollutionTable (pollution_level, aqius, aqicn)
                VALUES (%s, %s, %s)
                ON CONFLICT DO NOTHING
            """, (pollution_level, pollution_data['aqius'], pollution_data['aqicn']))
            
            # Load factairvisualtable
            weather_condition = weather_mapping.get(str(weather_data['ic']), "Unknown")
            cur.execute("""
                INSERT INTO factairvisualtable 
                (timestamp, location_id, pollution_id, temperature, humidity, 
                 pressure, wind_speed, weather_condition)
                SELECT %s, location_id, pollution_id, %s, %s, %s, %s, %s
                FROM dimLocationTable, dimMainPollutionTable
                WHERE city = %s AND state = %s AND pollution_level = %s
            """, (ts, weather_data['tp'], weather_data['hu'], weather_data['pr'], 
                 weather_data['ws'], weather_condition, location_data['city'], 
                 location_data['state'], pollution_level))
            
        conn.commit()
    
    finally:
        conn.close()

@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """Main flow to fetch AirVisual data and load into PostgreSQL."""
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated_data)

if __name__ == "__main__":
    # For local execution
    airvisual_pipeline_lat_long_v1()