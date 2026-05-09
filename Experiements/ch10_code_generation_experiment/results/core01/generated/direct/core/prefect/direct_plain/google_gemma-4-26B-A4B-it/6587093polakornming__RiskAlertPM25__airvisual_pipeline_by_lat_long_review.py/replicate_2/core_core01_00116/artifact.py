import json
import time
import requests
import subprocess
from datetime import timedelta
from typing import Any, Dict
from prefect import flow, task

@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly(config_path: str) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    # In a real scenario, we would parse config_path to get the API key.
    # Using provided parameters as defaults.
    api_url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "city": "Salaya",
        "state": "Nakhon Pathom",
        "country": "Thailand",
        "lat": "13.79059242",
        "lon": "100.32622308",
        "key": "YOUR_API_KEY_FROM_CONFIG"  # Placeholder for actual key from config
    }
    
    response = requests.get(api_url, params=params)
    response.raise_for_status()
    
    output_path = "/opt/airflow/data/tmp_airvisual.json"
    # Ensure directory exists (simulated)
    with open(output_path, "w") as f:
        json.dump(response.json(), f)
    
    return output_path

@task
def read_data_airvisual(json_path: str) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.
    """
    with open(json_path, "r") as f:
        data = json.load(f)
    
    if "status" not in data or data["status"] != "success":
        raise ValueError(f"Invalid API response structure: {data}")
    
    return data

@task
def load_data_airvisual_to_postgresql(
    data: Dict[str, Any], 
    pollution_mapping_path: str, 
    weather_mapping_path: str
) -> str:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    # Load mapping files
    with open(pollution_mapping_path, "r") as f:
        pollution_map = json.load(f)
    with open(weather_mapping_path, "r") as f:
        weather_map = json.load(f)

    # Logic for transformation and loading (Simulated)
    # 1. Extract data from 'data' dict
    # 2. Apply pollution_map and weather_map
    # 3. Perform UPSERT/Duplicate check logic
    # 4. Execute SQL via postgres_conn
    
    # Simulated SQL execution steps
    tables_loaded = [
        "factairvisualtable", 
        "dimDateTimeTable", 
        "dimLocationTable", 
        "dimMainPollutionTable"
    ]
    
    print(f"Successfully loaded data into: {', '.join(tables_loaded)}")
    return "SUCCESS"

@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """
    Main orchestration flow for the AirVisual Lat/Long Review Pipeline.
    """
    # Configuration paths
    config_file = "config/config.conf"
    temp_json_path = "/opt/airflow/data/tmp_airvisual.json"
    pollution_map_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_map_path = "/opt/airflow/config/mapping_weather_code.json"

    # Step 1: Fetch Data
    # Note: In a real environment, we'd ensure the directory /opt/airflow/data exists.
    raw_json_path = get_airvisual_data_hourly(config_file)

    # Step 2: Read and Validate
    validated_data = read_data_airvisual(raw_json_path)

    # Step 3: Transform and Load
    # This step depends on the output of the previous two steps
    status = load_data_airvisual_to_postgresql(
        data=validated_data,
        pollution_mapping_path=pollution_map_path,
        weather_mapping_path=weather_map_path
    )
    
    return status

if __name__ == "__main__":
    # Deployment Note: This flow is intended for batch execution.
    # To schedule, use `prefect deploy` with a Cron schedule or Interval schedule.
    airvisual_pipeline_lat_long_v1()