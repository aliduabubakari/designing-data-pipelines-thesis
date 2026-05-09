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
    
    api_key = config.get("AIRVISUAL_API_KEY", "")
    
    # API parameters
    params = {
        "lat": 13.79059242,
        "lon": 100.32622308,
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
def read_data_airvisual(data_path: str) -> Dict[str, Any]:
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
    data_path: str,
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json",
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json",
) -> Dict[str, List[Dict[str, Any]]]:
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    
    # Load data
    with open(data_path, "r") as f:
        airvisual_data = json.load(f)
    
    # Load mapping files
    pollution_mapping = {}
    if os.path.exists(pollution_mapping_path):
        with open(pollution_mapping_path, "r") as f:
            pollution_mapping = json.load(f)
    
    weather_mapping = {}
    if os.path.exists(weather_mapping_path):
        with open(weather_mapping_path, "r") as f:
            weather_mapping = json.load(f)
    
    # Extract current data
    current = airvisual_data["data"]["current"]
    location = airvisual_data["data"]["location"]
    
    # Transform and prepare data for loading
    # DimDateTimeTable
    datetime_record = {
        "datetime": current["pollution"]["ts"],
        "hour": int(current["pollution"]["ts"][11:13]),
        "day": int(current["pollution"]["ts"][8:10]),
        "month": int(current["pollution"]["ts"][5:7]),
        "year": int(current["pollution"]["ts"][0:4]),
    }
    
    # DimLocationTable
    location_record = {
        "location_id": f"{location['coordinates'][0]}_{location['coordinates'][1]}",
        "latitude": location["coordinates"][0],
        "longitude": location["coordinates"][1],
        "city": location.get("city", "Unknown"),
        "state": location.get("state", "Unknown"),
        "country": location.get("country", "Unknown"),
    }
    
    # DimMainPollutionTable
    main_pollutant = current["pollution"]["mainus"]
    pollution_record = {
        "pollution_id": main_pollutant,
        "pollution_name": pollution_mapping.get(main_pollutant, main_pollutant),
    }
    
    # FactAirVisualTable
    fact_record = {
        "datetime_id": datetime_record["datetime"],
        "location_id": location_record["location_id"],
        "pollution_id": pollution_record["pollution_id"],
        "aqius": current["pollution"]["aqius"],
        "aqicn": current["pollution"]["aqicn"],
        "p1": current["pollution"].get("p1", 0),
        "p2": current["pollution"].get("p2", 0),
        "temperature": current["weather"]["tp"],
        "humidity": current["weather"]["hu"],
        "weather_code": current["weather"]["ic"],
        "weather_description": weather_mapping.get(
            current["weather"]["ic"], "Unknown"
        ),
        "wind_speed": current["weather"]["ws"],
        "wind_direction": current["weather"]["wd"],
        "pressure": current["weather"]["pr"],
    }
    
    # Simulate database loading (in real implementation, use actual DB connection)
    loaded_data = {
        "factairvisualtable": [fact_record],
        "dimDateTimeTable": [datetime_record],
        "dimLocationTable": [location_record],
        "dimMainPollutionTable": [pollution_record],
    }
    
    # Here you would implement actual database loading logic
    # For example:
    # conn = get_postgres_connection()
    # insert_records(conn, "factairvisualtable", [fact_record])
    # insert_records(conn, "dimDateTimeTable", [datetime_record])
    # etc.
    
    return loaded_data


@flow(
    name="airvisual_pipeline_lat_long_v1",
    description="Fetch hourly air-quality data from the AirVisual API for a fixed location, validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.",
)
def airvisual_lat_long_review_pipeline():
    """Main pipeline flow for AirVisual data processing."""
    
    # Step 1: Fetch data from AirVisual API
    data_file_path = get_airvisual_data_hourly()
    
    # Step 2: Read and validate data
    validated_data = read_data_airvisual(data_file_path)
    
    # Step 3: Load data to PostgreSQL
    loaded_records = load_data_airvisual_to_postgresql(data_file_path)
    
    return loaded_records


if __name__ == "__main__":
    # For local execution
    # Note: For production, deploy this flow with appropriate scheduling
    airvisual_lat_long_review_pipeline()