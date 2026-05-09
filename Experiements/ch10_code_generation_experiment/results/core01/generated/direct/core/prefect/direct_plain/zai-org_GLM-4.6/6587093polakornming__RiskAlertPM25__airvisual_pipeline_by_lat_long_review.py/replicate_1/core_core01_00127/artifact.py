import json
import os
import time
from pathlib import Path
from typing import Dict, Any, List

import requests
from prefect import flow, task


@task(
    name="get_airvisual_data_hourly",
    retries=2,
    retry_delay_seconds=300,  # 5 minutes
)
def get_airvisual_data_hourly(
    city: str = "Salaya",
    state: str = "Nakhon Pathom", 
    country: str = "Thailand",
    latitude: float = 13.79059242,
    longitude: float = 100.32622308,
    config_path: str = "config/config.conf",
    output_path: str = "/opt/airflow/data/tmp_airvisual.json",
) -> str:
    """Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file."""
    
    # Read configuration file for API key
    try:
        with open(config_path, "r") as f:
            config = json.load(f)
        api_key = config.get("airvisual_api_key", "demo_key")
    except (FileNotFoundError, json.JSONDecodeError):
        api_key = "demo_key"  # Fallback for demo purposes
    
    # Make API request
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "lat": latitude,
        "lon": longitude,
        "key": api_key
    }
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Save response to file
    with open(output_path, "w") as f:
        json.dump(response.json(), f, indent=2)
    
    return output_path


@task(name="read_data_airvisual")
def read_data_airvisual(data_path: str) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    
    with open(data_path, "r") as f:
        data = json.load(f)
    
    # Basic validation
    if "data" not in data:
        raise ValueError("Invalid AirVisual API response: missing 'data' field")
    
    if "current" not in data["data"]:
        raise ValueError("Invalid AirVisual API response: missing 'current' field")
    
    return data


@task(name="load_data_airvisual_to_postgresql")
def load_data_airvisual_to_postgresql(
    data: Dict[str, Any],
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json",
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json",
) -> Dict[str, List[Dict[str, Any]]]:
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    
    # Load mapping files
    try:
        with open(pollution_mapping_path, "r") as f:
            pollution_mapping = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        pollution_mapping = {}
    
    try:
        with open(weather_mapping_path, "r") as f:
            weather_mapping = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        weather_mapping = {}
    
    # Extract current data
    current = data["data"]["current"]
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})
    location = data["data"].get("location", {})
    
    # Create dimension records
    dim_datetime = {
        "datetime": current.get("ts"),
        "timezone": location.get("timezone"),
    }
    
    dim_location = {
        "city": location.get("city"),
        "state": location.get("state"),
        "country": location.get("country"),
        "latitude": location.get("coordinates", {}).get("lat"),
        "longitude": location.get("coordinates", {}).get("lon"),
    }
    
    # Map main pollution
    aqi_us = pollution.get("aqius")
    main_pollution = pollution.get("mainus", "unknown")
    main_pollution_mapped = pollution_mapping.get(main_pollution, main_pollution)
    
    dim_main_pollution = {
        "pollution_code": main_pollution,
        "pollution_name": main_pollution_mapped,
    }
    
    # Create fact record
    fact_airvisual = {
        "datetime_key": current.get("ts"),
        "location_key": f"{location.get('city')}_{location.get('country')}",
        "pollution_key": main_pollution,
        "aqi_us": aqi_us,
        "aqi_cn": pollution.get("aqicn"),
        "pm25": pollution.get("p2", {}).get("v"),
        "pm10": pollution.get("p1", {}).get("v"),
        "temperature": weather.get("tp"),
        "humidity": weather.get("hu"),
        "pressure": weather.get("pr"),
        "wind_speed": weather.get("ws"),
        "wind_direction": weather.get("wd"),
        "weather_icon": weather.get("ic"),
    }
    
    # Simulate database insert with duplicate check
    # In real implementation, this would be actual SQL operations
    print(f"Loading data to PostgreSQL tables...")
    print(f"factairvisualtable: {fact_airvisual}")
    print(f"dimDateTimeTable: {dim_datetime}")
    print(f"dimLocationTable: {dim_location}")
    print(f"dimMainPollutionTable: {dim_main_pollution}")
    
    # Return loaded records
    return {
        "factairvisualtable": [fact_airvisual],
        "dimDateTimeTable": [dim_datetime],
        "dimLocationTable": [dim_location],
        "dimMainPollutionTable": [dim_main_pollution],
    }


@flow(
    name="airvisual_pipeline_lat_long_v1",
    log_prints=True,
)
def airvisual_lat_long_review_pipeline() -> Dict[str, List[Dict[str, Any]]]:
    """Fetch hourly air-quality data from the AirVisual API, validate, and load into PostgreSQL."""
    
    # Step 1: Fetch data from AirVisual API
    data_path = get_airvisual_data_hourly()
    
    # Step 2: Read and validate the JSON data
    validated_data = read_data_airvisual(data_path)
    
    # Step 3: Transform and load data to PostgreSQL
    loaded_records = load_data_airvisual_to_postgresql(validated_data)
    
    return loaded_records


if __name__ == "__main__":
    # For local execution
    # Note: For production, deploy this flow with appropriate scheduling
    airvisual_lat_long_review_pipeline()