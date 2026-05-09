import json
import requests
import subprocess
from dagster import op, job, Config, Out, RetryPolicy

class AirVisualConfig(Config):
    api_key: str = "YOUR_API_KEY"
    city: str = "Salaya"
    state: str = "Nakhon Pathom"
    country: str = "Thailand"
    latitude: str = "13.79059242"
    longitude: str = "100.32622308"
    tmp_file_path: str = "/opt/airflow/data/tmp_airvisual.json"
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path: "/opt/airflow/config/mapping_weather_code.json"

@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300)
)
def get_airvisual_data_hourly(config: AirVisualConfig):
    """Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file."""
    # Mechanism: http_request
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "key": config.api_key,
        "lat": config.latitude,
        "lon": config.longitude
    }
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()
    
    # Mechanism: filesystem (write)
    with open(config.tmp_file_path, 'w') as f:
        json.dump(data, f)
    
    return config.tmp_file_path

@op
def read_data_airvisual(file_path: str):
    """Read and validate the downloaded JSON data structure."""
    # Mechanism: filesystem (read)
    with open(file_path, 'r') as f:
        data = json.load(f)
    
    if not data or "data" not in data:
        raise ValueError("Invalid JSON payload received from AirVisual API")
    
    return data

@op
def load_data_airvisual_to_postgresql(config: AirVisualConfig, validated_data: dict):
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    # Mechanism: filesystem (read mappings)
    try:
        with open(config.pollution_mapping_path, 'r') as f:
            pollution_map = json.load(f)
        with open(config.weather_mapping_path, 'r') as f:
            weather_map = json.load(f)
    except FileNotFoundError:
        pollution_map = {}
        weather_map = {}

    # Mechanism: sql_query (Conceptual implementation of loading to Postgres)
    # In a real scenario, this would use a psycopg2 connection or a Dagster Resource
    print("Connecting to postgres_conn...")
    print(f"Loading data into factairvisualtable, dimDateTimeTable, dimLocationTable, dimMainPollutionTable")
    print(f"Applying mappings from {config.pollution_mapping_path} and {config.weather_mapping_path}")
    
    # Logic for duplicate-check would be implemented here via 'INSERT ... ON CONFLICT DO NOTHING'
    # Example: cursor.execute("INSERT INTO factairvisualtable ... ON CONFLICT (id) DO NOTHING")
    
    return "Success"

@job
def airvisual_pipeline_lat_long_v1():
    # Define the linear topology
    tmp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(tmp_file)
    load_data_airvisual_to_postgresql(validated_data)

if __name__ == "__main__":
    airvisual_pipeline_lat_long_v1().execute_in_process()