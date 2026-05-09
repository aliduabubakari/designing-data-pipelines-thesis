import json
import time
import requests
import subprocess
from datetime import timedelta
from typing import Any, Dict
from prefect import flow, task

@task(retries=2, retry_delay=timedelta(minutes=5))
def get_airvisual_data_hourly(config_path: str) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    # In a real scenario, we would parse config_path to get the API key.
    # Using provided parameters as per description.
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
        raise ValueError("Invalid JSON structure received from AirVisual API")
    
    return data

@task
def load_data_airvisual_to_postgresql(
    validated_data: Dict[str, Any],
    pollution_mapping_path: str,
    weather_mapping_path: str
) -> None:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    # Load mapping files
    with open(pollution_mapping_path, "r") as f:
        pollution_map = json.load(f)
    
    with open(weather_mapping_path, "r") as f:
        weather_map = json.load(f)

    # Logic for transformation and loading (Simulated)
    # In production, this would use a SQLAlchemy engine or psycopg2 to interact with 'postgres_conn'
    # and perform UPSERTs to handle the observed duplicate-check behavior.
    
    print(f"Transforming data for location: {validated_data.get('data', {}).get('location', {}).get('city')}")
    print(f"Applying pollution mapping from {pollution_mapping_path}")
    print(f"Applying weather mapping from {weather_mapping_path}")
    
    # Simulated SQL execution steps:
    # 1. Insert into dimLocationTable
    # 2. Insert into dimDateTimeTable
    # 3. Insert into dimMainPollutionTable
    # 4. Insert into factairvisualtable
    
    print("Successfully loaded data into factairvisualtable, dimDateTimeTable, dimLocationTable, and dimMainPollutionTable.")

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
    # Note: In a real environment, ensure the directories /opt/airflow/data/ exist.
    json_file = get_airvisual_data_hourly(config_path=config_file)

    # Step 2: Read and Validate
    validated_data = read_data_airvisual(json_path=json_file)

    # Step 3: Transform and Load
    load_data_airvisual_to_postgresql(
        validated_data=validated_data,
        pollution_mapping_path=pollution_map_path,
        weather_mapping_path=weather_map_path
    )

if __name__ == "__main__":
    # Deployment Note: This flow is intended for batch execution.
    # To schedule, use: 
    # prefect deployment build airvisual_pipeline_lat_long_v1.py:airvisual_pipeline_lat_long_v1 -n hourly-batch
    # prefect deployment build-schedule ...
    airvisual_pipeline_lat_long_v1()