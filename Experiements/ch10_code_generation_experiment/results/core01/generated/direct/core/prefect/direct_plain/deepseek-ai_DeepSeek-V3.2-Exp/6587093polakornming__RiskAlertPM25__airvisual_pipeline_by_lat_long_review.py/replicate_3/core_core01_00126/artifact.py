import json
import os
import requests
from datetime import datetime
from typing import Dict, Any, Optional
import subprocess
import time

import psycopg2
from psycopg2.extras import execute_values
from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.logging import get_run_logger


@task(
    retries=2,
    retry_delay_seconds=300,
    cache_key_fn=task_input_hash,
    cache_expiration_seconds=3600
)
def get_airvisual_data_hourly() -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist as JSON file.
    """
    logger = get_run_logger()
    
    # Read configuration
    config_path = "config/config.conf"
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Configuration file not found: {config_path}")
    
    with open(config_path, 'r') as f:
        config = json.load(f)
    
    api_key = config.get("api_key")
    if not api_key:
        raise ValueError("API key not found in configuration")
    
    # API parameters
    params = {
        "lat": 13.79059242,
        "lon": 100.32622308,
        "key": api_key
    }
    
    url = "http://api.airvisual.com/v2/nearest_city"
    
    logger.info(f"Fetching AirVisual data for lat={params['lat']}, lon={params['lon']}")
    
    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        # Save to temporary file
        output_path = "/opt/airflow/data/tmp_airvisual.json"
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        
        with open(output_path, 'w') as f:
            json.dump(data, f, indent=2)
        
        logger.info(f"Data saved to {output_path}")
        return output_path
        
    except requests.exceptions.RequestException as e:
        logger.error(f"API request failed: {e}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON response: {e}")
        raise


@task
def read_data_airvisual(json_file_path: str) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.
    """
    logger = get_run_logger()
    
    if not os.path.exists(json_file_path):
        raise FileNotFoundError(f"JSON file not found: {json_file_path}")
    
    with open(json_file_path, 'r') as f:
        data = json.load(f)
    
    # Validate required structure
    required_keys = ["status", "data"]
    if not all(key in data for key in required_keys):
        raise ValueError(f"Missing required keys in response. Expected: {required_keys}")
    
    if data["status"] != "success":
        raise ValueError(f"API returned non-success status: {data['status']}")
    
    if "data" not in data or not isinstance(data["data"], dict):
        raise ValueError("Invalid data structure in response")
    
    # Validate nested structure
    data_section = data["data"]
    required_nested = ["city", "state", "country", "current"]
    if not all(key in data_section for key in required_nested):
        raise ValueError(f"Missing required data keys: {required_nested}")
    
    logger.info(f"Successfully validated data for {data_section['city']}, {data_section['state']}")
    return data


@task
def load_data_airvisual_to_postgresql(validated_data: Dict[str, Any]) -> Dict[str, int]:
    """
    Transform validated air-quality data and load fact and dimension tables.
    """
    logger = get_run_logger()
    
    # Load mapping files
    pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"
    
    pollution_mapping = {}
    weather_mapping = {}
    
    if os.path.exists(pollution_mapping_path):
        with open(pollution_mapping_path, 'r') as f:
            pollution_mapping = json.load(f)
    
    if os.path.exists(weather_mapping_path):
        with open(weather_mapping_path, 'r') as f:
            weather_mapping = json.load(f)
    
    data = validated_data["data"]
    current = data["current"]
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})
    
    # Extract and transform data
    timestamp_str = pollution.get("ts", weather.get("ts", ""))
    timestamp = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00")) if timestamp_str else datetime.utcnow()
    
    location_data = {
        "city": data["city"],
        "state": data["state"],
        "country": data["country"],
        "latitude": data.get("location", {}).get("coordinates", [])[1] if data.get("location", {}).get("coordinates") else 13.79059242,
        "longitude": data.get("location", {}).get("coordinates", [])[0] if data.get("location", {}).get("coordinates") else 100.32622308
    }
    
    pollution_data = {
        "aqius": pollution.get("aqius"),
        "mainus": pollution_mapping.get(str(pollution.get("mainus", "")), pollution.get("mainus", "")),
        "aqicn": pollution.get("aqicn"),
        "maincn": pollution_mapping.get(str(pollution.get("maincn", "")), pollution.get("maincn", ""))
    }
    
    weather_data = {
        "temperature": weather.get("tp"),
        "pressure": weather.get("pr"),
        "humidity": weather.get("hu"),
        "wind_speed": weather.get("ws"),
        "wind_direction": weather.get("wd"),
        "weather_code": weather_mapping.get(str(weather.get("ic", "")), weather.get("ic", ""))
    }
    
    # Database connection (in production, use Prefect secrets or blocks)
    conn = psycopg2.connect(
        host="localhost",
        database="airquality",
        user="postgres",
        password="postgres",
        port=5432
    )
    
    results = {}
    
    try:
        with conn.cursor() as cur:
            # Insert dimDateTimeTable
            cur.execute("""
                INSERT INTO dimDateTimeTable 
                (timestamp, year, month, day, hour, minute, second, day_of_week)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (timestamp) DO NOTHING
                RETURNING datetime_id
            """, (
                timestamp,
                timestamp.year,
                timestamp.month,
                timestamp.day,
                timestamp.hour,
                timestamp.minute,
                timestamp.second,
                timestamp.weekday()
            ))
            
            datetime_id = cur.fetchone()
            if datetime_id:
                datetime_id = datetime_id[0]
                results["dimDateTimeTable"] = 1
            
            # Insert dimLocationTable
            cur.execute("""
                INSERT INTO dimLocationTable 
                (city, state, country, latitude, longitude)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (city, state, country) DO NOTHING
                RETURNING location_id
            """, (
                location_data["city"],
                location_data["state"],
                location_data["country"],
                location_data["latitude"],
                location_data["longitude"]
            ))
            
            location_id = cur.fetchone()
            if location_id:
                location_id = location_id[0]
                results["dimLocationTable"] = 1
            
            # Insert dimMainPollutionTable
            cur.execute("""
                INSERT INTO dimMainPollutionTable 
                (pollutant_code_us, pollutant_name_us, pollutant_code_cn, pollutant_name_cn)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (pollutant_code_us, pollutant_code_cn) DO NOTHING
                RETURNING pollution_id
            """, (
                pollution.get("mainus"),
                pollution_data["mainus"],
                pollution.get("maincn"),
                pollution_data["maincn"]
            ))
            
            pollution_id = cur.fetchone()
            if pollution_id:
                pollution_id = pollution_id[0]
                results["dimMainPollutionTable"] = 1
            
            # Insert factairvisualtable
            if datetime_id and location_id and pollution_id:
                cur.execute("""
                    INSERT INTO factairvisualtable 
                    (datetime_id, location_id, pollution_id, aqius, aqicn, 
                     temperature, pressure, humidity, wind_speed, wind_direction, weather_code)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (datetime_id, location_id) DO NOTHING
                    RETURNING fact_id
                """, (
                    datetime_id,
                    location_id,
                    pollution_id,
                    pollution_data["aqius"],
                    pollution_data["aqicn"],
                    weather_data["temperature"],
                    weather_data["pressure"],
                    weather_data["humidity"],
                    weather_data["wind_speed"],
                    weather_data["wind_direction"],
                    weather_data["weather_code"]
                ))
                
                fact_id = cur.fetchone()
                if fact_id:
                    results["factairvisualtable"] = 1
            
            conn.commit()
            logger.info(f"Database inserts completed: {results}")
            
    except Exception as e:
        conn.rollback()
        logger.error(f"Database operation failed: {e}")
        raise
    finally:
        conn.close()
    
    return results


@flow(
    name="airvisual_pipeline_lat_long_v1",
    description="Fetch hourly air-quality data from AirVisual API and load into PostgreSQL"
)
def airvisual_pipeline_lat_long_v1():
    """
    Main pipeline flow for AirVisual data processing.
    """
    logger = get_run_logger()
    logger.info("Starting AirVisual pipeline")
    
    # Step 1: Fetch data from API
    json_file_path = get_airvisual_data_hourly()
    
    # Step 2: Read and validate data
    validated_data = read_data_airvisual(json_file_path)
    
    # Step 3: Load data to PostgreSQL
    load_results = load_data_airvisual_to_postgresql(validated_data)
    
    logger.info(f"Pipeline completed successfully. Loaded records: {load_results}")
    return load_results


if __name__ == "__main__":
    # For local execution
    # Note: For production scheduling, deploy with:
    # prefect deployment build pipeline.py:airvisual_pipeline_lat_long_v1 -n airvisual-daily
    # prefect deployment apply airvisual_pipeline_lat_long_v1-deployment.yaml
    # Then schedule via UI or CLI with appropriate cron expression
    airvisual_pipeline_lat_long_v1()