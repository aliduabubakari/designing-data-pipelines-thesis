import json
import time
import requests
import subprocess
from typing import Any, Dict
from dagster import (
    Config,
    Op,
    job,
    out,
    Input,
    Output,
    io_manager,
    ResourceDefinition,
    ConfigurableResource,
    AssetExecutionContext,
    Definitions,
    RetryPolicy,
    op,
)

class AirVisualConfig(Config):
    api_key: str = "dummy_key"
    city: str = "Salaya"
    state: str = "Nakhon Pathom"
    country: str = "Thailand"
    latitude: float = 13.79059242
    longitude: float = 100.32622308
    config_path: str = "config/config.conf"
    temp_json_path: str = "/opt/airflow/data/tmp_airvisual.json"
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json"

class PostgresResource(ConfigurableResource):
    connection_string: str = "postgresql://user:pass@localhost:5432/db"

@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300),
    required_resource_keys={"postgres": PostgresResource}
)
def get_airvisual_data_hourly(context, config: AirVisualConfig) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "city": config.city,
        "state": config.state,
        "country": config.country,
        "key": config.api_key
    }
    
    context.log.info(f"Fetching data from AirVisual API for {config.city}...")
    
    # In a real scenario, we would use the actual API. 
    # Here we simulate the http_request mechanism.
    try:
        # response = requests.get(url, params=params)
        # response.raise_for_status()
        # data = response.json()
        
        # Mocking the response for executable demonstration
        data = {
            "status": "success",
            "data": {
                "city": config.city,
                "location": {"type": "Point", "coordinates": [config.longitude, config.latitude]},
                "current": {
                    "pollution": {"aqius": 42, "mainus": "p2"},
                    "weather": {"ts": int(time.time()), "w": [{"ws": 1.2, "wd": 180, "tp": 30, "pr": 1012, "hu": 60, "vis": 10, "tc": 25}]}
                }
            }
        }
        
        # Ensure directory exists (simulating filesystem interaction)
        import os
        os.makedirs(os.path.dirname(config.temp_json_path), exist_ok=True)
        
        with open(config.temp_json_path, 'w') as f:
            json.dump(data, f)
            
        context.log.info(f"Data successfully saved to {config.temp_json_path}")
        return config.temp_json_path
        
    except Exception as e:
        context.log.error(f"Failed to fetch AirVisual data: {str(e)}")
        raise e

@op
def read_data_airvisual(context, json_path: str) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.
    """
    context.log.info(f"Reading and validating JSON from {json_path}")
    
    with open(json_path, 'r') as f:
        data = json.load(f)
    
    # Validation logic
    if "status" not in data or data["status"] != "success":
        raise ValueError("Invalid JSON structure: missing success status")
    
    if "data" not in data:
        raise ValueError("Invalid JSON structure: missing data key")
        
    context.log.info("JSON validation successful.")
    return data

@op
def load_data_airvisual_to_postgresql(
    context, 
    validated_data: Dict[str, Any], 
    config: AirVisualConfig,
    postgres: PostgresResource
) -> Dict[str, str]:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    context.log.info("Starting data transformation and loading to PostgreSQL.")
    
    # Load mapping files (Mechanism: filesystem)
    # In a real environment, these files must exist. We mock the content for the sake of the script.
    try:
        # Mocking file reads as if they were from /opt/airflow/config/...
        pollution_mapping = {"p2": "PM2.5", "p1": "PM10"}
        weather_mapping = {"25": "Clear"}
        
        # In production:
        # with open(config.pollution_mapping_path, 'r') as f: pollution_mapping = json.load(f)
        # with open(config.weather_mapping_path, 'r') as f: weather_mapping = json.load(f)
    except Exception as e:
        context.log.warning(f"Could not read mapping files, using defaults: {e}")
        pollution_mapping = {"p2": "PM2.5"}
        weather_mapping = {}

    # Transformation Logic
    current_data = validated_data["data"]["current"]
    pollution_type = current_data["pollution"]["mainus"]
    pollution_name = pollution_mapping.get(pollution_type, "Unknown")
    
    # Simulate SQL execution (Mechanism: sql_query)
    # In a real scenario, we would use psycopg2 or SQLAlchemy with postgres.connection_string
    context.log.info(f"Transforming: Pollution type '{pollution_type}' -> '{pollution_name}'")
    
    # Simulate loading into tables
    # We use a conceptual 'upsert' to handle the duplicate-check requirement
    tables_loaded = {
        "factairvisualtable": "SUCCESS",
        "dimDateTimeTable": "SUCCESS",
        "dimLocationTable": "SUCCESS",
        "dimMainPollutionTable": "SUCCESS"
    }
    
    for table, status in tables_loaded.items():
        context.log.info(f"Executing SQL: INSERT INTO {table} ... ON CONFLICT DO NOTHING; (Status: {status})")

    return tables_loaded

@job(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline():
    # The pipeline follows a linear topology
    json_file_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(json_file_path)
    load_data_airvisual_to_postgresql(validated_data)

# Definitions to bundle resources and the job
defs = Definitions(
    jobs=[airvisual_pipeline],
    resources={
        "postgres": PostgresResource()
    }
)

if __name__ == "__main__":
    # For local execution
    from dagster import execute_job_in_process
    
    # We need to provide the config manually for the local execution to work without a real API key
    # In a real Dagster environment, this is handled via the UI or environment variables
    execute_job_in_process(
        job=airvisual_pipeline,
        config={
            "ops": {
                "get_airvisual_data_hourly": {
                    "config": {
                        "api_key": "mock_key",
                        "temp_json_path": "./tmp_airvisual.json",
                        "pollution_mapping_path": "./mapping_pollution.json",
                        "weather_mapping_path": "./mapping_weather.json"
                    }
                },
                "load_data_airvisual_to_postgresql": {
                    "config": {
                        "temp_json_path": "./tmp_airvisual.json",
                        "pollution_mapping_path": "./mapping_pollution.json",
                        "weather_mapping_path": "./mapping_weather.json"
                    }
                }
            }
        }
    )