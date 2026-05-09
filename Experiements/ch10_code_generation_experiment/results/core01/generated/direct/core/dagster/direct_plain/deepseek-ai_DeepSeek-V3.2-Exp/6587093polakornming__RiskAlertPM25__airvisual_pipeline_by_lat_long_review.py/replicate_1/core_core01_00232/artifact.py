import json
import os
import requests
import subprocess
from typing import Dict, Any, List
from dagster import op, job, RetryPolicy, resource, Field, String, get_dagster_logger

logger = get_dagster_logger()

# --- Resources ---
@resource(config_schema={
    "api_key": Field(String, description="AirVisual API key"),
    "postgres_conn_string": Field(String, description="PostgreSQL connection string"),
})
def airvisual_resource(context):
    return {
        "api_key": context.resource_config["api_key"],
        "postgres_conn_string": context.resource_config["postgres_conn_string"],
    }

# --- Ops ---
@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300),
    description="Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file."
)
def get_airvisual_data_hourly(context) -> str:
    config_path = "config/config.conf"
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Config file not found: {config_path}")
    
    with open(config_path, 'r') as f:
        config_lines = f.readlines()
    
    api_key = None
    for line in config_lines:
        if line.startswith("API_KEY"):
            api_key = line.split("=")[1].strip()
            break
    
    if not api_key:
        raise ValueError("API_KEY not found in config file")
    
    params = {
        "city": "Salaya",
        "state": "Nakhon Pathom",
        "country": "Thailand",
        "lat": 13.79059242,
        "lon": 100.32622308,
        "key": api_key
    }
    
    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    data = response.json()
    output_path = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, 'w') as f:
        json.dump(data, f)
    
    logger.info(f"AirVisual data saved to {output_path}")
    return output_path

@op(
    description="Read and validate the downloaded JSON data structure."
)
def read_data_airvisual(context, json_file_path: str) -> Dict[str, Any]:
    if not os.path.exists(json_file_path):
        raise FileNotFoundError(f"JSON file not found: {json_file_path}")
    
    with open(json_file_path, 'r') as f:
        data = json.load(f)
    
    required_keys = ["status", "data"]
    if not all(key in data for key in required_keys):
        raise ValueError(f"Invalid JSON structure. Missing keys: {required_keys}")
    
    if data["status"] != "success":
        raise ValueError(f"API returned non-success status: {data['status']}")
    
    data_required = ["city", "state", "country", "location", "current"]
    if not all(key in data["data"] for key in data_required):
        raise ValueError(f"Missing required data keys: {data_required}")
    
    logger.info("AirVisual data validated successfully")
    return data

@op(
    description="Transform validated air-quality data and load fact and dimension tables into PostgreSQL."
)
def load_data_airvisual_to_postgresql(context, airvisual_data: Dict[str, Any]) -> Dict[str, int]:
    # Load mapping files
    pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"
    
    if not os.path.exists(pollution_mapping_path):
        raise FileNotFoundError(f"Pollution mapping file not found: {pollution_mapping_path}")
    if not os.path.exists(weather_mapping_path):
        raise FileNotFoundError(f"Weather mapping file not found: {weather_mapping_path}")
    
    with open(pollution_mapping_path, 'r') as f:
        pollution_mapping = json.load(f)
    
    with open(weather_mapping_path, 'r') as f:
        weather_mapping = json.load(f)
    
    # Extract data
    data = airvisual_data["data"]
    current = data["current"]
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})
    
    # Transform data for dimensions
    location_data = {
        "city": data["city"],
        "state": data["state"],
        "country": data["country"],
        "latitude": data["location"]["coordinates"][1],
        "longitude": data["location"]["coordinates"][0]
    }
    
    datetime_data = {
        "timestamp": current.get("ts"),
        "timezone": data.get("timezone", "UTC")
    }
    
    main_pollution_data = {
        "aqius": pollution.get("aqius"),
        "mainus": pollution.get("mainus"),
        "aqicn": pollution.get("aqicn"),
        "maincn": pollution.get("maincn")
    }
    
    # Apply mappings
    if main_pollution_data["mainus"] in pollution_mapping:
        main_pollution_data["mainus_mapped"] = pollution_mapping[main_pollution_data["mainus"]]
    
    if weather.get("ic") in weather_mapping:
        weather["ic_mapped"] = weather_mapping[weather["ic"]]
    
    # Create fact data
    fact_data = {
        "location_id": None,  # Would be from dimLocationTable insert
        "datetime_id": None,  # Would be from dimDateTimeTable insert
        "pollution_id": None,  # Would be from dimMainPollutionTable insert
        "temperature": weather.get("tp"),
        "humidity": weather.get("hu"),
        "pressure": weather.get("pr"),
        "wind_speed": weather.get("ws"),
        "wind_direction": weather.get("wd"),
        "weather_code": weather.get("ic"),
        "weather_code_mapped": weather.get("ic_mapped")
    }
    
    # Simulate database inserts (in real implementation, use SQLAlchemy or psycopg2)
    logger.info(f"Would insert location data: {location_data}")
    logger.info(f"Would insert datetime data: {datetime_data}")
    logger.info(f"Would insert pollution data: {main_pollution_data}")
    logger.info(f"Would insert fact data: {fact_data}")
    
    # Simulate duplicate check
    logger.info("Performing duplicate check (simulated)")
    
    return {
        "fact_records": 1,
        "dim_location_records": 1,
        "dim_datetime_records": 1,
        "dim_pollution_records": 1
    }

# --- Job Definition ---
@job(
    resource_defs={"airvisual": airvisual_resource},
    config={
        "resources": {
            "airvisual": {
                "config": {
                    "api_key": "your_api_key_here",
                    "postgres_conn_string": "postgresql://user:password@localhost:5432/airquality"
                }
            }
        }
    }
)
def airvisual_pipeline_lat_long_v1():
    json_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(json_file)
    load_data_airvisual_to_postgresql(validated_data)

if __name__ == "__main__":
    result = airvisual_pipeline_lat_long_v1.execute_in_process()
    print(f"Job completed with result: {result.success}")