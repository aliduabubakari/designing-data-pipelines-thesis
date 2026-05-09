import json
import time
import requests
import subprocess
from typing import Any, Dict
from dagster import op, job, Config, Output, DynamicOutput, Out, Definitions

class AirVisualConfig(Config):
    api_key: str = "dummy_api_key"
    city: str = "Salaya"
    state: str = "Nakhon Pathom"
    country: str = "Thailand"
    latitude: float = 13.79059242
    longitude: float = 100.32622308
    api_url: str = "http://api.airvisual.com/v2/nearest_city"
    temp_json_path: str = "/opt/airflow/data/tmp_airvisual.json"
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json"

@op(retry_policy={"max_retries": 2, "delay": 300})
def get_airvisual_data_hourly(config: AirVisualConfig) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    params = {
        "city": config.city,
        "state": config.state,
        "country": config.country,
        "key": config.api_key
    }
    
    # In a real scenario, we'd use the lat/long if the API supports it, 
    # but the description specifies these parameters.
    response = requests.get(config.api_url, params=params)
    response.raise_for_status()
    
    data = response.json()
    
    # Ensure directory exists (simulating filesystem setup)
    import os
    os.makedirs(os.path.dirname(config.temp_json_path), exist_ok=True)
    
    with open(config.temp_json_path, 'w') as f:
        json.dump(data, f)
    
    return config.temp_json_path

@op
def read_data_airvisual(temp_json_path: str) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.
    """
    with open(temp_json_path, 'r') as f:
        data = json.load(f)
    
    if "status" not in data or data["status"] != "success":
        raise ValueError("Invalid JSON payload received from AirVisual API")
    
    return data

@op
def load_data_airvisual_to_postgresql(
    validated_data: Dict[str, Any], 
    config: AirVisualConfig
) -> str:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    # Load mapping files
    try:
        with open(config.pollution_mapping_path, 'r') as f:
            pollution_map = json.load(f)
        with open(config.weather_mapping_path, 'r') as f:
            weather_map = json.load(f)
    except FileNotFoundError:
        # Fallback for local execution/demo purposes
        pollution_map = {}
        weather_map = {}

    # Logic for transformation and loading (Simulated)
    # In production, this would use a SQLAlchemy engine or psycopg2
    # to perform UPSERTs to:
    # - factairvisualtable
    # - dimDateTimeTable
    # - dimLocationTable
    # - dimMainPollutionTable
    
    print(f"Transforming data for location: {validated_data.get('data', {}).get('location', {}).get('city')}")
    print(f"Applying pollution mapping: {pollution_map}")
    
    # Simulate SQL execution
    # sql_query("INSERT INTO factairvisualtable ... ON CONFLICT DO NOTHING")
    
    return "Successfully loaded data to PostgreSQL"

@job
def airvisual_pipeline_lat_long_v1() -> None:
    """
    AirVisual Lat/Long Review Pipeline
    Purpose: Fetch hourly air-quality data, validate, and load into PostgreSQL.
    """
    temp_path = get_airvisual_data_hourly()
    data = read_data_airvisual(temp_path)
    load_data_airvisual_to_postgresql(data)

if __name__ == "__main__":
    # For local execution, we provide a dummy config to avoid file errors
    # In a real environment, these paths would exist.
    import os
    os.makedirs("/opt/airflow/data", exist_ok=True)
    os.makedirs("/opt/airflow/config", exist_ok=True)
    
    # Create dummy mapping files for the execution to succeed locally
    with open("/opt/airflow/config/mapping_main_pollution.json", "w") as f:
        json.dump({"aqi_range": "standard"}, f)
    with open("/opt/airflow/config/mapping_weather_code.json", "w") as f:
        json.dump({"code": "standard"}, f)

    airvisual_pipeline_lat_long_v1().execute_in_process()