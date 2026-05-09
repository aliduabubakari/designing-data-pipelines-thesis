import json
import requests
import psycopg2
from psycopg2 import extras
from prefect import flow, task
from datetime import timedelta

# Configuration Constants
CONFIG_PATH = "config/config.conf"
TMP_JSON_PATH = "/opt/airflow/data/tmp_airvisual.json"
POLLUTION_MAPPING_PATH = "/opt/airflow/config/mapping_main_pollution.json"
WEATHER_MAPPING_PATH = "/opt/airflow/config/mapping_weather_code.json"

# API Parameters
API_PARAMS = {
    "CITY": "Salaya",
    "STATE": "Nakhon Pathom",
    "COUNTRY": "Thailand",
    "LATITUDE": "13.79059242",
    "LONGITUDE": "100.32622308"
}

def load_config(path):
    """Helper to simulate reading config.conf for API Key"""
    try:
        with open(path, 'r') as f:
            # Assuming key=value format
            return {line.split('=')[0]: line.split('=')[1].strip() for line in f if '=' in line}
    except FileNotFoundError:
        return {"API_KEY": "default_api_key"}

@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly():
    """Fetch hourly air-quality data from the AirVisual API and persist as JSON."""
    config = load_config(CONFIG_PATH)
    api_key = config.get("API_KEY")
    
    # Using the nearest_city endpoint as specified in the description
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "key": api_key,
        "lat": API_PARAMS["LATITUDE"],
        "lon": API_PARAMS["LONGITUDE"]
    }
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()
    
    with open(TMP_JSON_PATH, 'w') as f:
        json.dump(data, f)
    
    return TMP_JSON_PATH

@task
def read_data_airvisual(file_path):
    """Read and validate the downloaded JSON data structure."""
    with open(file_path, 'r') as f:
        data = json.load(f)
    
    if not data or "data" not in data:
        raise ValueError("Invalid JSON payload: 'data' key missing")
    
    return data

@task
def load_data_airvisual_to_postgresql(file_path):
    """Transform validated data and load into PostgreSQL fact and dimension tables."""
    # Load mapping files
    with open(POLLUTION_MAPPING_PATH, 'r') as f:
        pollution_map = json.load(f)
    with open(WEATHER_MAPPING_PATH, 'r') as f:
        weather_map = json.load(f)
    
    with open(file_path, 'r') as f:
        raw_data = json.load(f)
    
    # Database connection (using placeholders for credentials)
    conn = psycopg2.connect(
        dbname="postgres", 
        user="postgres", 
        password="password", 
        host="localhost"
    )
    cur = conn.cursor()
    
    try:
        # Extract data from AirVisual response
        data_payload = raw_data.get("data", {})
        city_info = data_payload.get("city", {})
        current_info = data_payload.get("current", {})
        
        # 1. dimLocationTable
        cur.execute(
            "INSERT INTO dimLocationTable (city, state, country) VALUES (%s, %s, %s) "
            "ON CONFLICT DO NOTHING",
            (city_info.get("name"), city_info.get("state"), city_info.get("country"))
        )
        
        # 2. dimMainPollutionTable
        pollution_val = current_info.get("pollution", {}).get("main pollutant", {}).get("name")
        mapped_pollution = pollution_map.get(pollution_val, pollution_val)
        cur.execute(
            "INSERT INTO dimMainPollutionTable (pollutant_name) VALUES (%s) "
            "ON CONFLICT DO NOTHING",
            (mapped_pollution,)
        )
        
        # 3. dimDateTimeTable
        ts = current_info.get("pollution", {}).get("ts")
        cur.execute(
            "INSERT INTO dimDateTimeTable (timestamp) VALUES (%s) "
            "ON CONFLICT DO NOTHING",
            (ts,)
        )
        
        # 4. factairvisualtable
        # Guard against duplicate inserts using the timestamp and location
        cur.execute(
            "INSERT INTO factairvisualtable (ts, city, pollution_value, weather_code) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
            (
                ts, 
                city_info.get("name"), 
                current_info.get("pollution", {}).get("aqius"),
                current_info.get("weather", {}).get("mpfi")
            )
        )
        
        conn.commit()
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cur.close()
        conn.close()

@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_lat_long_review_pipeline():
    """
    Orchestration flow for AirVisual data extraction and loading.
    Deployment scheduling: This flow can be scheduled via Prefect Cloud/Server 
    using a Cron schedule (e.g., '0 * * * *' for hourly).
    """
    # Step 1: Fetch data
    json_file = get_airvisual_data_hourly()
    
    # Step 2: Validate data
    # Note: read_data_airvisual is used for validation; 
    # the load task uses the file path for transformation.
    validated_data = read_data_airvisual(json_file)
    
    # Step 3: Load to Postgres
    load_data_airvisual_to_postgresql(json_file)

if __name__ == "__main__":
    airvisual_lat_long_review_pipeline()