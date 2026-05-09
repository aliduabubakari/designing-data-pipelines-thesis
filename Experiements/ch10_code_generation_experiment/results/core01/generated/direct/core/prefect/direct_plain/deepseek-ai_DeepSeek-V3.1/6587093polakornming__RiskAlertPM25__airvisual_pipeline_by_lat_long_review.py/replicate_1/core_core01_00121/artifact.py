from prefect import flow, task
from prefect.tasks import task_inputs
import requests
import json
import psycopg2
from psycopg2.extras import execute_values
from typing import Dict, Any
import os
from datetime import datetime

@task(retries=2, retry_delay=300)
def get_airvisual_data_hourly() -> str:
    """Fetch hourly air-quality data from AirVisual API and save as temporary JSON file."""
    # Load configuration from file
    config_path = "config/config.conf"
    with open(config_path, 'r') as config_file:
        config = json.load(config_file)
    
    api_key = config.get('api_key')
    if not api_key:
        raise ValueError("API key not found in config file")
    
    params = {
        'lat': 13.79059242,
        'lon': 100.32622308,
        'key': api_key
    }
    
    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params)
    response.raise_for_status()
    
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
    
    # Basic validation of required fields
    required_fields = ['status', 'data']
    if not all(field in data for field in required_fields):
        raise ValueError("Invalid API response structure")
    
    if data['status'] != 'success':
        raise ValueError(f"API returned error status: {data.get('message', 'Unknown error')}")
    
    return data

@task
def load_data_airvisual_to_postgresql(airvisual_data: Dict[str, Any]) -> None:
    """Transform validated air-quality data and load fact and dimension tables."""
    # Load mapping files
    with open('/opt/airflow/config/mapping_main_pollution.json', 'r') as f:
        pollution_mapping = json.load(f)
    
    with open('/opt/airflow/config/mapping_weather_code.json', 'r') as f:
        weather_mapping = json.load(f)
    
    # Extract data
    current_data = airvisual_data['data']['current']
    pollution_data = current_data['pollution']
    weather_data = current_data['weather']
    
    # Transform data for database loading
    timestamp = datetime.fromisoformat(current_data['ts'].replace('Z', '+00:00'))
    
    # Database connection - credentials should be handled via Prefect secrets
    conn = psycopg2.connect(
        host=os.getenv('POSTGRES_HOST'),
        database=os.getenv('POSTGRES_DB'),
        user=os.getenv('POSTGRES_USER'),
        password=os.getenv('POSTGRES_PASSWORD')
    )
    
    try:
        with conn.cursor() as cur:
            # Load dimDateTimeTable
            datetime_data = (
                timestamp,
                timestamp.date(),
                timestamp.hour,
                timestamp.minute,
                timestamp.strftime('%A'),
                timestamp.strftime('%B')
            )
            cur.execute("""
                INSERT INTO dimDateTimeTable (timestamp, date, hour, minute, day_of_week, month)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                RETURNING datetime_id
            """, datetime_data)
            datetime_id = cur.fetchone()[0] if cur.rowcount > 0 else None
            
            # Load dimLocationTable
            location_data = (
                13.79059242,
                100.32622308,
                "Salaya",
                "Nakhon Pathom",
                "Thailand"
            )
            cur.execute("""
                INSERT INTO dimLocationTable (latitude, longitude, city, state, country)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                RETURNING location_id
            """, location_data)
            location_id = cur.fetchone()[0] if cur.rowcount > 0 else None
            
            # Load dimMainPollutionTable
            pollution_desc = pollution_mapping.get(str(pollution_data.get('mainus', 'unknown')), 'Unknown')
            cur.execute("""
                INSERT INTO dimMainPollutionTable (pollution_code, pollution_description)
                VALUES (%s, %s)
                ON CONFLICT DO NOTHING
                RETURNING pollution_id
            """, (pollution_data.get('mainus'), pollution_desc))
            pollution_id = cur.fetchone()[0] if cur.rowcount > 0 else None
            
            # Load factairvisualtable
            fact_data = (
                datetime_id,
                location_id,
                pollution_id,
                pollution_data.get('aqius'),
                pollution_data.get('aqicn'),
                weather_data.get('tp'),
                weather_data.get('pr'),
                weather_data.get('hu'),
                weather_data.get('ws'),
                weather_data.get('wd'),
                weather_mapping.get(str(weather_data.get('ic')), 'Unknown')
            )
            cur.execute("""
                INSERT INTO factairvisualtable 
                (datetime_id, location_id, pollution_id, aqius, aqicn, temperature, 
                 pressure, humidity, wind_speed, wind_direction, weather_condition)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
            """, fact_data)
            
        conn.commit()
    finally:
        conn.close()

@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """Main flow to fetch, validate, and load AirVisual data."""
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated_data)

if __name__ == "__main__":
    # Schedule configuration would be added here for deployment
    # Example: flow.schedule = CronSchedule("0 * * * *")
    airvisual_pipeline_lat_long_v1()