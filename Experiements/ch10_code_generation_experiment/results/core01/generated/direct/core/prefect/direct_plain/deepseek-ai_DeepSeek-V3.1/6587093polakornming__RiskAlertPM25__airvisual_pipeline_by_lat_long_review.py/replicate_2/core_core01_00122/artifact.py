from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import requests
import json
import psycopg2
from psycopg2.extras import execute_values
from typing import Dict, Any, List
import logging

logger = logging.getLogger(__name__)

@task(retries=2, retry_delay=timedelta(minutes=5), cache_key_fn=task_input_hash)
def get_airvisual_data_hourly() -> str:
    """Fetch hourly air-quality data from AirVisual API and save as JSON file."""
    config_path = "config/config.conf"
    output_path = "/opt/airflow/data/tmp_airvisual.json"
    
    try:
        with open(config_path, 'r') as f:
            config = json.load(f)
    except FileNotFoundError:
        logger.warning(f"Config file {config_path} not found, using default values")
        config = {"api_key": "default_key"}
    
    params = {
        "key": config.get("api_key"),
        "city": "Salaya",
        "state": "Nakhon Pathom", 
        "country": "Thailand",
        "lat": 13.79059242,
        "lon": 100.32622308
    }
    
    response = requests.get("http://api.airvisual.com/v2/nearest_city", params=params)
    response.raise_for_status()
    
    data = response.json()
    
    with open(output_path, 'w') as f:
        json.dump(data, f, indent=2)
    
    return output_path

@task
def read_data_airvisual(json_file_path: str) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    try:
        with open(json_file_path, 'r') as f:
            data = json.load(f)
        
        # Basic validation
        required_fields = ['status', 'data']
        if not all(field in data for field in required_fields):
            raise ValueError("Missing required fields in API response")
        
        if data['status'] != 'success':
            raise ValueError(f"API returned non-success status: {data['status']}")
        
        return data
        
    except Exception as e:
        logger.error(f"Failed to read/validate JSON data: {e}")
        raise

@task
def load_data_airvisual_to_postgresql(validated_data: Dict[str, Any]) -> None:
    """Transform validated air-quality data and load into PostgreSQL tables."""
    try:
        # Load mapping files
        with open('/opt/airflow/config/mapping_main_pollution.json', 'r') as f:
            pollution_mapping = json.load(f)
        
        with open('/opt/airflow/config/mapping_weather_code.json', 'r') as f:
            weather_mapping = json.load(f)
        
        # Extract data
        current_data = validated_data['data']['current']
        pollution_data = current_data['pollution']
        weather_data = current_data['weather']
        
        # Connect to PostgreSQL (credentials should be handled via Prefect blocks)
        conn = psycopg2.connect(
            host="localhost",
            database="airquality",
            user="postgres",
            password="password"  # Should use Prefect secret management
        )
        cursor = conn.cursor()
        
        # Load dimDateTimeTable
        datetime_data = [
            (weather_data['ts'], weather_data['ts'].split('T')[0], weather_data['ts'].split('T')[1])
        ]
        execute_values(cursor, """
            INSERT INTO dimDateTimeTable (timestamp, date, time)
            VALUES %s ON CONFLICT DO NOTHING
        """, datetime_data)
        
        # Load dimLocationTable  
        location_data = [
            (13.79059242, 100.32622308, "Salaya", "Nakhon Pathom", "Thailand")
        ]
        execute_values(cursor, """
            INSERT INTO dimLocationTable (latitude, longitude, city, state, country)
            VALUES %s ON CONFLICT DO NOTHING
        """, location_data)
        
        # Load dimMainPollutionTable
        pollution_key = pollution_data.get('mainus', 'unknown')
        mapped_pollution = pollution_mapping.get(pollution_key, 'Unknown')
        pollution_dim_data = [(pollution_key, mapped_pollution)]
        execute_values(cursor, """
            INSERT INTO dimMainPollutionTable (pollution_code, pollution_description)
            VALUES %s ON CONFLICT DO NOTHING
        """, pollution_dim_data)
        
        # Load factairvisualtable
        fact_data = [(
            weather_data['ts'],
            13.79059242,
            100.32622308,
            pollution_key,
            pollution_data.get('aqius'),
            pollution_data.get('aqicn'),
            weather_data.get('tp'),
            weather_data.get('pr'),
            weather_data.get('hu'),
            weather_data.get('ws'),
            weather_data.get('wd'),
            weather_mapping.get(weather_data.get('ic', 'unknown'), 'Unknown')
        )]
        execute_values(cursor, """
            INSERT INTO factairvisualtable 
            (timestamp, latitude, longitude, main_pollutant, aqius, aqicn, 
             temperature, pressure, humidity, wind_speed, wind_direction, weather_condition)
            VALUES %s ON CONFLICT DO NOTHING
        """, fact_data)
        
        conn.commit()
        cursor.close()
        conn.close()
        
    except Exception as e:
        logger.error(f"Failed to load data into PostgreSQL: {e}")
        raise

@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """Main flow to fetch, validate, and load AirVisual air quality data."""
    json_file_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(json_file_path)
    load_data_airvisual_to_postgresql(validated_data)

if __name__ == "__main__":
    # Schedule deployment would be configured separately via Prefect deployment CLI
    # Example: prefect deployment create ./flow.py --name airvisual-daily --cron "0 * * * *"
    airvisual_pipeline_lat_long_v1()