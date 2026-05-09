import json
import os
import requests
from dagster import op, job, resource, Field, String
from typing import Dict, Any

# Minimal resource stubs
@resource(config_schema={"api_key": Field(String, description="AirVisual API key")})
def airvisual_api_resource(context):
    return context.resource_config

@resource(config_schema={"conn_string": Field(String, description="PostgreSQL connection string")})
def postgres_resource(context):
    return context.resource_config

# Pipeline steps
@op(
    required_resource_keys={"airvisual_api"},
    config_schema={
        "city": Field(String, default="Salaya"),
        "state": Field(String, default="Nakhon Pathom"),
        "country": Field(String, default="Thailand"),
        "latitude": Field(String, default="13.79059242"),
        "longitude": Field(String, default="100.32622308"),
        "output_path": Field(String, default="/opt/airflow/data/tmp_airvisual.json")
    }
)
def get_airvisual_data_hourly(context):
    api_key = context.resources.airvisual_api["api_key"]
    params = {
        "city": context.op_config["city"],
        "state": context.op_config["state"],
        "country": context.op_config["country"],
        "lat": context.op_config["latitude"],
        "lon": context.op_config["longitude"],
        "key": api_key
    }
    
    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    output_path = context.op_config["output_path"]
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    return output_path

@op
def read_data_airvisual(context, json_file_path):
    with open(json_file_path, 'r') as f:
        data = json.load(f)
    
    # Basic validation - check if expected structure exists
    if 'data' not in data or 'current' not in data['data']:
        raise ValueError("Invalid AirVisual API response structure")
    
    return data

@op(
    required_resource_keys={"postgres_db"},
    config_schema={
        "pollution_mapping_path": Field(String, default="/opt/airflow/config/mapping_main_pollution.json"),
        "weather_mapping_path": Field(String, default="/opt/airflow/config/mapping_weather_code.json")
    }
)
def load_data_airvisual_to_postgresql(context, validated_data):
    # Load mapping files
    pollution_mapping_path = context.op_config["pollution_mapping_path"]
    weather_mapping_path = context.op_config["weather_mapping_path"]
    
    with open(pollution_mapping_path, 'r') as f:
        pollution_mapping = json.load(f)
    
    with open(weather_mapping_path, 'r') as f:
        weather_mapping = json.load(f)
    
    # Transform and load data (simplified implementation)
    # In a real implementation, this would include proper data transformation
    # and database operations with duplicate checking
    
    conn_string = context.resources.postgres_db["conn_string"]
    context.log.info(f"Loading data to PostgreSQL: {conn_string}")
    
    # Placeholder for actual database operations
    # This would include inserting into factairvisualtable, dimDateTimeTable,
    # dimLocationTable, and dimMainPollutionTable
    
    return "Data loaded successfully"

@job
def airvisual_pipeline_lat_long_v1():
    json_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(json_file)
    load_data_airvisual_to_postgresql(validated_data)

if __name__ == "__main__":
    # Minimal configuration for local execution
    run_config = {
        "resources": {
            "airvisual_api": {"config": {"api_key": "your_api_key_here"}},
            "postgres_db": {"config": {"conn_string": "postgresql://user:pass@localhost/db"}}
        },
        "ops": {
            "get_airvisual_data_hourly": {
                "config": {
                    "city": "Salaya",
                    "state": "Nakhon Pathom", 
                    "country": "Thailand",
                    "latitude": "13.79059242",
                    "longitude": "100.32622308",
                    "output_path": "/tmp/tmp_airvisual.json"
                }
            },
            "load_data_airvisual_to_postgresql": {
                "config": {
                    "pollution_mapping_path": "mapping_main_pollution.json",
                    "weather_mapping_path": "mapping_weather_code.json"
                }
            }
        }
    }
    
    result = airvisual_pipeline_lat_long_v1.execute_in_process(run_config=run_config)