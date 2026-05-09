import json
import os
from typing import Any, Dict

import requests
import psycopg2
from prefect import flow, task
from prefect.logging import get_run_logger

# Configuration constants
CONFIG_PATH = "config/config.conf"
TEMP_JSON_PATH = "/opt/airflow/data/tmp_airvisual.json"
POLLUTION_MAP_PATH = "/opt/airflow/config/mapping_main_pollution.json"
WEATHER_MAP_PATH = "/opt/airflow/config/mapping_weather_code.json"
# Default DB connection string; override via environment variable in production
DB_CONN_STR = os.getenv("POSTGRES_CONN", "host=localhost dbname=airvisual user=airvisual password=airvisual")

@task(retries=2, retry_delay_seconds=300)
def fetch_airvisual_data(lat: float, lon: float, city: str, state: str, country: str) -> str:
    """
    Mechanism: http_request
    Fetches hourly air-quality data from the AirVisual API and persists it as a temporary JSON file.
    """
    logger = get_run_logger()
    logger.info(f"Fetching AirVisual data for {city}, {state}, {country} at ({lat}, {lon})")

    # In production, read API key from CONFIG_PATH or secure secret store
    api_key = os.getenv("AIRVISUAL_API_KEY", "demo_key")
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "lat": lat,
        "lon": lon,
        "key": api_key
    }

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    os.makedirs(os.path.dirname(TEMP_JSON_PATH), exist_ok=True)
    with open(TEMP_JSON_PATH, "w") as f:
        json.dump(data, f, indent=2)

    logger.info(f"Successfully saved API response to {TEMP_JSON_PATH}")
    return TEMP_JSON_PATH

@task
def validate_airvisual_data(json_path: str) -> Dict[str, Any]:
    """
    Mechanism: python_callable
    Reads and validates the downloaded JSON data structure.
    """
    logger = get_run_logger()
    logger.info(f"Reading and validating JSON from {json_path}")

    with open(json_path, "r") as f:
        data = json.load(f)

    # Validate expected top-level structure from AirVisual API
    if "data" not in data:
        raise ValueError("Invalid AirVisual API response: missing 'data' key")
    if "current" not in data.get("data", {}):
        raise ValueError("Invalid AirVisual API response: missing 'current' data")

    logger.info("JSON payload validated successfully.")
    return data

@task
def load_airvisual_to_postgresql(validated_data: Dict[str, Any], pollution_map_path: str, weather_map_path: str, db_conn_str: str) -> None:
    """
    Mechanism: sql_query
    Transforms validated air-quality data and loads fact and dimension tables into PostgreSQL.
    Includes duplicate-check behavior via ON CONFLICT.
    """
    logger = get_run_logger()
    logger.info("Loading transformed data into PostgreSQL...")

    # Load mapping configurations
    with open(pollution_map_path, "r") as f:
        pollution_map = json.load(f)
    with open(weather_map_path, "r") as f:
        weather_map = json.load(f)

    # Extract current measurements
    current = validated_data.get("data", {}).get("current", {})
    aqi = current.get("aqi", 0)
    pm25 = current.get("tp25", 0.0)
    pm10 = current.get("tp10", 0.0)
    weather_code = current.get("ic", "01d")
    timestamp = current.get("dt", 0)

    # Connect to PostgreSQL
    conn = psycopg2.connect(db_conn_str)
    cur = conn.cursor()

    try:
        # 1. Load/Update Dimension: Location
        cur.execute("""
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (city, state, country) DO NOTHING;
        """, ("Salaya", "Nakhon Pathom", "Thailand", 13.79059242, 100.32622308))

        # 2. Load/Update Dimension: Main Pollution (using mapping)
        normalized_pollution = pollution_map.get(str(aqi), "Unknown")
        cur.execute("""
            INSERT INTO dimMainPollutionTable (aqi, normalized_pollution_level)
            VALUES (%s, %s)
            ON CONFLICT (aqi) DO NOTHING;
        """, (aqi, normalized_pollution))

        # 3. Load/Update Dimension: DateTime
        cur.execute("""
            INSERT INTO dimDateTimeTable (unix_timestamp, measurement_time)
            VALUES (%s, %s)
            ON CONFLICT (unix_timestamp) DO NOTHING;
        """, (timestamp, timestamp))

        # 4. Load Fact: AirVisual Measurements
        cur.execute("""
            INSERT INTO factairvisualtable (location_id, datetime_id, aqi, pm25, pm10, weather_code)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_id, datetime_id) DO NOTHING;
        """, (1, timestamp, aqi, pm25, pm10, weather_code))

        conn.commit()
        logger.info("Successfully loaded and transformed data into PostgreSQL tables.")
    except Exception as e:
        conn.rollback()
        logger.error(f"Database load failed: {e}")
        raise e
    finally:
        cur.close()
        conn.close()

@flow(name="airvisual_pipeline_lat_long_v1")
def run_airvisual_pipeline():
    """
    Orchestrates the AirVisual Lat/Long Review Pipeline.
    Topology: Linear
    Schedule: Configure via Prefect CLI (`prefect deployment create`) or UI with a cron/interval expression.
    """
    # Step 1: Fetch data
    json_path = fetch_airvisual_data(
        lat=13.79059242,
        lon=100.32622308,
        city="Salaya",
        state="Nakhon Pathom",
        country="Thailand"
    )

    # Step 2: Validate data
    validated_data = validate_airvisual_data(json_path)

    # Step 3: Load to PostgreSQL
    load_airvisual_to_postgresql(
        validated_data=validated_data,
        pollution_map_path=POLLUTION_MAP_PATH,
        weather_map_path=WEATHER_MAP_PATH,
        db_conn_str=DB_CONN_STR
    )

if __name__ == "__main__":
    run_airvisual_pipeline()