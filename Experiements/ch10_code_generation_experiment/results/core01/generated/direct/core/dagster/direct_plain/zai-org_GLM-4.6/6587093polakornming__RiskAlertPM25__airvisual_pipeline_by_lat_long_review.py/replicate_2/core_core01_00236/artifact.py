import json
import os
import time
from datetime import datetime, timedelta
from typing import Dict, Any, List, Tuple

import requests
from dagster import (
    op,
    job,
    Out,
    In,
    configured,
    OpExecutionContext,
    Failure,
    retry,
    RetryPolicy,
)


@op(
    retry_policy=RetryPolicy(max_retries=2, delay=timedelta(minutes=5)),
    out=Out(str),
)
def get_airvisual_data_hourly(context: OpExecutionContext) -> str:
    """Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file."""
    # Configuration parameters
    city = "Salaya"
    state = "Nakhon Pathom"
    country = "Thailand"
    latitude = "13.79059242"
    longitude = "100.32622308"
    
    # API endpoint
    api_url = "http://api.airvisual.com/v2/nearest_city"
    
    # Read API key from config (simplified - in production use secrets management)
    api_key = os.getenv("AIRVISUAL_API_KEY", "your_api_key_here")
    
    # Make HTTP request
    params = {
        "lat": latitude,
        "lon": longitude,
        "key": api_key
    }
    
    try:
        response = requests.get(api_url, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        # Create data directory if it doesn't exist
        data_dir = "/opt/airflow/data"
        os.makedirs(data_dir, exist_ok=True)
        
        # Save to temporary file
        temp_file_path = os.path.join(data_dir, "tmp_airvisual.json")
        with open(temp_file_path, "w") as f:
            json.dump(data, f, indent=2)
        
        context.log.info(f"Successfully fetched and saved data to {temp_file_path}")
        return temp_file_path
        
    except requests.RequestException as e:
        raise Failure(f"Failed to fetch data from AirVisual API: {str(e)}")
    except Exception as e:
        raise Failure(f"Error processing AirVisual data: {str(e)}")


@op(
    out=Out(Dict[str, Any]),
)
def read_data_airvisual(context: OpExecutionContext, temp_file_path: str) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    try:
        with open(temp_file_path, "r") as f:
            data = json.load(f)
        
        # Basic validation
        if not isinstance(data, dict):
            raise ValueError("Invalid JSON structure: expected dictionary")
        
        if "data" not in data:
            raise ValueError("Invalid JSON structure: missing 'data' field")
        
        if "current" not in data["data"]:
            raise ValueError("Invalid JSON structure: missing 'current' field")
        
        context.log.info("Successfully validated AirVisual data structure")
        return data
        
    except json.JSONDecodeError as e:
        raise Failure(f"Invalid JSON format: {str(e)}")
    except Exception as e:
        raise Failure(f"Error reading AirVisual data: {str(e)}")


@op(
    required_resource_keys={"postgres"},
)
def load_data_airvisual_to_postgresql(
    context: OpExecutionContext,
    airvisual_data: Dict[str, Any],
    temp_file_path: str
) -> Tuple[List[str], List[str], List[str], List[str]]:
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    
    # Read mapping files
    config_dir = "/opt/airflow/config"
    pollution_mapping_path = os.path.join(config_dir, "mapping_main_pollution.json")
    weather_mapping_path = os.path.join(config_dir, "mapping_weather_code.json")
    
    try:
        # Load pollution mapping
        with open(pollution_mapping_path, "r") as f:
            pollution_mapping = json.load(f)
        
        # Load weather code mapping
        with open(weather_mapping_path, "r") as f:
            weather_mapping = json.load(f)
        
    except FileNotFoundError as e:
        context.log.warning(f"Mapping file not found: {str(e)}. Using empty mappings.")
        pollution_mapping = {}
        weather_mapping = {}
    
    # Extract data from AirVisual response
    current_data = airvisual_data["data"]["current"]
    pollution = current_data.get("pollution", {})
    weather = current_data.get("weather", {})
    location = airvisual_data["data"].get("location", {})
    
    # Get database connection
    pg_conn = context.resources.postgres.get_connection()
    cursor = pg_conn.cursor()
    
    try:
        # Process and load dimension tables first
        
        # 1. Load dimDateTimeTable
        timestamp = datetime.fromisoformat(current_data.get("ts", datetime.now().isoformat()))
        date_id = timestamp.strftime("%Y%m%d")
        time_id = timestamp.strftime("%H%M%S")
        
        # Check for existing datetime record
        cursor.execute(
            "SELECT id FROM dimDateTimeTable WHERE date_id = %s AND time_id = %s",
            (date_id, time_id)
        )
        datetime_record = cursor.fetchone()
        
        if not datetime_record:
            cursor.execute(
                """
                INSERT INTO dimDateTimeTable (date_id, time_id, full_timestamp, year, month, day, hour, minute, second)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    date_id,
                    time_id,
                    timestamp,
                    timestamp.year,
                    timestamp.month,
                    timestamp.day,
                    timestamp.hour,
                    timestamp.minute,
                    timestamp.second
                )
            )
            datetime_id = cursor.fetchone()[0]
        else:
            datetime_id = datetime_record[0]
        
        # 2. Load dimLocationTable
        location_key = f"{location.get('country', '')}_{location.get('state', '')}_{location.get('city', '')}"
        
        cursor.execute(
            "SELECT id FROM dimLocationTable WHERE location_key = %s",
            (location_key,)
        )
        location_record = cursor.fetchone()
        
        if not location_record:
            cursor.execute(
                """
                INSERT INTO dimLocationTable (location_key, country, state, city, latitude, longitude)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    location_key,
                    location.get("country", ""),
                    location.get("state", ""),
                    location.get("city", ""),
                    location.get("coordinates", {}).get("lat", 0),
                    location.get("coordinates", {}).get("lon", 0)
                )
            )
            location_id = cursor.fetchone()[0]
        else:
            location_id = location_record[0]
        
        # 3. Load dimMainPollutionTable
        main_pollution = pollution.get("main", "unknown")
        pollution_info = pollution_mapping.get(main_pollution, {"name": main_pollution, "description": "Unknown"})
        
        cursor.execute(
            "SELECT id FROM dimMainPollutionTable WHERE pollution_code = %s",
            (main_pollution,)
        )
        pollution_record = cursor.fetchone()
        
        if not pollution_record:
            cursor.execute(
                """
                INSERT INTO dimMainPollutionTable (pollution_code, pollution_name, description)
                VALUES (%s, %s, %s)
                RETURNING id
                """,
                (
                    main_pollution,
                    pollution_info.get("name", main_pollution),
                    pollution_info.get("description", "Unknown")
                )
            )
            pollution_id = cursor.fetchone()[0]
        else:
            pollution_id = pollution_record[0]
        
        # 4. Load factAirVisualTable (check for duplicates)
        cursor.execute(
            """
            SELECT id FROM factAirVisualTable 
            WHERE datetime_id = %s AND location_id = %s
            """,
            (datetime_id, location_id)
        )
        existing_fact = cursor.fetchone()
        
        if not existing_fact:
            cursor.execute(
                """
                INSERT INTO factAirVisualTable (
                    datetime_id, location_id, pollution_id,
                    aqius, aqicn, main_pollution_us, main_pollution_cn,
                    p1, p2, o3, n2, so2, co, temperature, pressure, humidity, wind_speed, wind_direction
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    datetime_id,
                    location_id,
                    pollution_id,
                    pollution.get("aqius", 0),
                    pollution.get("aqicn", 0),
                    pollution.get("mainus", ""),
                    pollution.get("maincn", ""),
                    pollution.get("p1", 0),
                    pollution.get("p2", 0),
                    pollution.get("o3", 0),
                    pollution.get("n2", 0),
                    pollution.get("so2", 0),
                    pollution.get("co", 0),
                    weather.get("tp", 0),
                    weather.get("pr", 0),
                    weather.get("hu", 0),
                    weather.get("ws", 0),
                    weather.get("wd", 0)
                )
            )
            context.log.info("Inserted new fact record")
        else:
            context.log.info("Fact record already exists, skipping insert")
        
        # Commit transaction
        pg_conn.commit()
        
        # Return table names for downstream use
        return (
            ["factAirVisualTable"],
            ["dimDateTimeTable"],
            ["dimLocationTable"],
            ["dimMainPollutionTable"]
        )
        
    except Exception as e:
        pg_conn.rollback()
        raise Failure(f"Error loading data to PostgreSQL: {str(e)}")
    finally:
        cursor.close()
        pg_conn.close()


@job(
    resource_defs={
        "postgres": None,  # This would be configured with actual PostgreSQL resource
    }
)
def airvisual_pipeline_lat_long_v1():
    """AirVisual Lat/Long Review Pipeline - Fetch air quality data and load to PostgreSQL."""
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated_data, temp_file)


if __name__ == "__main__":
    # Execute the job locally for testing
    result = airvisual_pipeline_lat_long_v1.execute_in_process()
    print(f"Job execution result: {result.success}")