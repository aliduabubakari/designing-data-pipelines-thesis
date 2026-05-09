import json
import os
import time
from datetime import datetime
from typing import Dict, Any, List

import requests
from dagster import (
    op,
    job,
    In,
    Out,
    configurable,
    OpExecutionContext,
    Failure,
    retry,
    RetryPolicy,
)


@configurable
def get_airvisual_config():
    return {
        "api_key": os.getenv("AIRVISUAL_API_KEY", "your_api_key_here"),
        "city": "Salaya",
        "state": "Nakhon Pathom",
        "country": "Thailand",
        "latitude": 13.79059242,
        "longitude": 100.32622308,
        "base_url": "http://api.airvisual.com/v2/nearest_city",
        "temp_file_path": "/opt/airflow/data/tmp_airvisual.json",
        "config_file_path": "config/config.conf",
    }


@op(
    out=Out(str),
    retry_policy=RetryPolicy(max_retries=2, delay=300),  # 5 minutes delay
    required_resource_keys={"io_manager"},
)
def get_airvisual_data_hourly(context: OpExecutionContext) -> str:
    """Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file."""
    config = get_airvisual_config()
    
    # Ensure data directory exists
    os.makedirs(os.path.dirname(config["temp_file_path"]), exist_ok=True)
    
    # Build API request URL
    params = {
        "lat": config["latitude"],
        "lon": config["longitude"],
        "key": config["api_key"]
    }
    
    try:
        context.log.info(f"Fetching AirVisual data for lat={config['latitude']}, lon={config['longitude']}")
        
        # Make HTTP request to AirVisual API
        response = requests.get(config["base_url"], params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        
        # Validate response structure
        if "status" not in data or data["status"] != "success":
            raise Failure(f"API returned unsuccessful status: {data}")
        
        if "data" not in data:
            raise Failure("API response missing 'data' field")
        
        # Write data to temporary file
        with open(config["temp_file_path"], "w") as f:
            json.dump(data, f, indent=2)
        
        context.log.info(f"Successfully saved AirVisual data to {config['temp_file_path']}")
        return config["temp_file_path"]
        
    except requests.exceptions.RequestException as e:
        raise Failure(f"Failed to fetch data from AirVisual API: {str(e)}")
    except (IOError, OSError) as e:
        raise Failure(f"Failed to write data to file: {str(e)}")


@op(
    out=Out(Dict[str, Any]),
    required_resource_keys={"io_manager"},
)
def read_data_airvisual(context: OpExecutionContext, temp_file_path: str) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    try:
        context.log.info(f"Reading AirVisual data from {temp_file_path}")
        
        # Read JSON file
        with open(temp_file_path, "r") as f:
            data = json.load(f)
        
        # Validate required fields
        required_fields = ["status", "data"]
        for field in required_fields:
            if field not in data:
                raise Failure(f"Missing required field: {field}")
        
        # Validate nested data structure
        if "current" not in data["data"]:
            raise Failure("Missing 'current' field in data")
        
        if "pollution" not in data["data"]["current"]:
            raise Failure("Missing 'pollution' field in current data")
        
        if "weather" not in data["data"]["current"]:
            raise Failure("Missing 'weather' field in current data")
        
        context.log.info("Successfully validated AirVisual data structure")
        return data
        
    except (IOError, OSError) as e:
        raise Failure(f"Failed to read file {temp_file_path}: {str(e)}")
    except json.JSONDecodeError as e:
        raise Failure(f"Invalid JSON in file {temp_file_path}: {str(e)}")


@op(
    out=Out(List[str]),
    required_resource_keys={"io_manager", "postgres"},
)
def load_data_airvisual_to_postgresql(
    context: OpExecutionContext,
    validated_data: Dict[str, Any]
) -> List[str]:
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    
    # Mapping file paths
    pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"
    
    try:
        # Load mapping files
        with open(pollution_mapping_path, "r") as f:
            pollution_mapping = json.load(f)
        
        with open(weather_mapping_path, "r") as f:
            weather_mapping = json.load(f)
        
        # Extract data from validated payload
        current_data = validated_data["data"]["current"]
        pollution_data = current_data["pollution"]
        weather_data = current_data["weather"]
        location_data = validated_data["data"]["location"]
        
        # Get database connection
        db = context.resources.postgres
        
        # Process and load dimension tables first
        
        # Load DateTime dimension
        timestamp = datetime.fromisoformat(pollution_data["ts"].replace("Z", "+00:00"))
        datetime_id = timestamp.strftime("%Y%m%d%H%M")
        
        db.execute("""
            INSERT INTO dimDateTimeTable (datetime_id, datetime, year, month, day, hour, minute)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime_id) DO NOTHING
        """, (
            datetime_id,
            timestamp,
            timestamp.year,
            timestamp.month,
            timestamp.day,
            timestamp.hour,
            timestamp.minute
        ))
        
        # Load Location dimension
        location_id = f"{location_data['coordinates'][0]}_{location_data['coordinates'][1]}"
        db.execute("""
            INSERT INTO dimLocationTable (location_id, latitude, longitude, city, state, country)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_id) DO NOTHING
        """, (
            location_id,
            location_data["coordinates"][0],
            location_data["coordinates"][1],
            location_data.get("city", "Unknown"),
            location_data.get("state", "Unknown"),
            location_data.get("country", "Unknown")
        ))
        
        # Load Main Pollution dimension
        main_pollution = pollution_mapping.get(str(pollution_data["mainus"]), "Unknown")
        db.execute("""
            INSERT INTO dimMainPollutionTable (pollution_type, description)
            VALUES (%s, %s)
            ON CONFLICT (pollution_type) DO NOTHING
        """, (pollution_data["mainus"], main_pollution))
        
        # Load Fact table
        db.execute("""
            INSERT INTO factairvisualtable (
                datetime_id, location_id, aqi, pm25, pm10, o3, no2, so2, co,
                main_pollution, temperature, pressure, humidity, wind_speed, wind_direction
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime_id, location_id) DO NOTHING
        """, (
            datetime_id,
            location_id,
            pollution_data.get("aqius"),
            pollution_data.get("p2", {}).get("v"),
            pollution_data.get("p1", {}).get("v"),
            pollution_data.get("o3", {}).get("v"),
            pollution_data.get("n2", {}).get("v"),
            pollution_data.get("s2", {}).get("v"),
            pollution_data.get("co", {}).get("v"),
            pollution_data.get("mainus"),
            weather_data.get("tp"),
            weather_data.get("pr"),
            weather_data.get("hu"),
            weather_data.get("ws"),
            weather_data.get("wd")
        ))
        
        context.log.info("Successfully loaded data to PostgreSQL tables")
        
        return [
            "factairvisualtable",
            "dimDateTimeTable",
            "dimLocationTable",
            "dimMainPollutionTable"
        ]
        
    except (IOError, OSError) as e:
        raise Failure(f"Failed to read mapping files: {str(e)}")
    except Exception as e:
        raise Failure(f"Failed to load data to PostgreSQL: {str(e)}")


@job(
    resource_defs={
        "postgres": None,  # To be configured with actual PostgreSQL resource
        "io_manager": None,  # Default IO manager
    }
)
def airvisual_pipeline_lat_long_v1():
    """AirVisual Lat/Long Review Pipeline - Fetch air-quality data and load to PostgreSQL."""
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    loaded_tables = load_data_airvisual_to_postgresql(validated_data)


if __name__ == "__main__":
    # Execute the job locally for testing
    result = airvisual_pipeline_lat_long_v1.execute_in_process()
    print(f"Job execution result: {result}")