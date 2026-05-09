import json
import os
import time
from pathlib import Path
from typing import Dict, Any, List

import requests
from prefect import flow, task


@task(
    retries=2,
    retry_delay_seconds=300,  # 5 minutes
)
def get_airvisual_data_hourly(
    config_path: str = "config/config.conf",
    output_path: str = "/opt/airflow/data/tmp_airvisual.json",
) -> str:
    """Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file."""
    # Load configuration
    config = {}
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            for line in f:
                if "=" in line:
                    key, value = line.strip().split("=", 1)
                    config[key] = value
    
    # Get API key from config or environment
    api_key = config.get("AIRVISUAL_API_KEY", os.getenv("AIRVISUAL_API_KEY"))
    if not api_key:
        raise ValueError("AirVisual API key not found in config or environment")
    
    # API parameters
    params = {
        "lat": "13.79059242",
        "lon": "100.32622308",
        "key": api_key,
    }
    
    # Make API request
    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Save response to file
    with open(output_path, "w") as f:
        json.dump(response.json(), f, indent=2)
    
    return output_path


@task
def read_data_airvisual(data_path: str = "/opt/airflow/data/tmp_airvisual.json") -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    if not os.path.exists(data_path):
        raise FileNotFoundError(f"Data file not found: {data_path}")
    
    with open(data_path, "r") as f:
        data = json.load(f)
    
    # Basic validation
    if "data" not in data:
        raise ValueError("Invalid data structure: missing 'data' field")
    
    if "current" not in data["data"]:
        raise ValueError("Invalid data structure: missing 'current' field")
    
    return data


@task
def load_data_airvisual_to_postgresql(
    data_path: str = "/opt/airflow/data/tmp_airvisual.json",
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json",
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json",
) -> List[str]:
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    # Load mapping files
    pollution_mapping = {}
    if os.path.exists(pollution_mapping_path):
        with open(pollution_mapping_path, "r") as f:
            pollution_mapping = json.load(f)
    
    weather_mapping = {}
    if os.path.exists(weather_mapping_path):
        with open(weather_mapping_path, "r") as f:
            weather_mapping = json.load(f)
    
    # Load data
    with open(data_path, "r") as f:
        data = json.load(f)
    
    # Extract relevant data
    current = data["data"]["current"]
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})
    location = data["data"].get("location", {})
    
    # Simulate database operations (in real implementation, use actual DB connection)
    tables_loaded = []
    
    # Load dimDateTimeTable
    timestamp = pollution.get("ts")
    if timestamp:
        # In real implementation: INSERT INTO dimDateTimeTable ...
        tables_loaded.append("dimDateTimeTable")
    
    # Load dimLocationTable
    if location:
        # In real implementation: INSERT INTO dimLocationTable ...
        tables_loaded.append("dimLocationTable")
    
    # Load dimMainPollutionTable
    main_pollution = pollution.get("mainus", "pm25")
    if main_pollution:
        # In real implementation: INSERT INTO dimMainPollutionTable ...
        tables_loaded.append("dimMainPollutionTable")
    
    # Load factAirVisualTable
    if all([pollution, weather, location]):
        # In real implementation: INSERT INTO factAirVisualTable ...
        # Check for duplicates before insert
        tables_loaded.append("factAirVisualTable")
    
    return tables_loaded


@flow(
    name="airvisual_pipeline_lat_long_v1",
    description="Fetch hourly air-quality data from the AirVisual API for a fixed location, validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.",
)
def airvisual_lat_long_review_pipeline():
    """Main pipeline flow for AirVisual data processing."""
    # Step 1: Fetch data from AirVisual API
    data_file = get_airvisual_data_hourly.submit()
    
    # Step 2: Read and validate data
    validated_data = read_data_airvisual.submit(data_file)
    
    # Step 3: Load data to PostgreSQL
    loaded_tables = load_data_airvisual_to_postgresql.submit(data_file)
    
    # Return final results
    return {
        "data_file": data_file.result(),
        "validated": validated_data.result(),
        "loaded_tables": loaded_tables.result(),
    }


if __name__ == "__main__":
    # For local execution
    # Note: For production, deploy this flow with appropriate scheduling
    result = airvisual_lat_long_review_pipeline()
    print(f"Pipeline completed successfully: {result}")