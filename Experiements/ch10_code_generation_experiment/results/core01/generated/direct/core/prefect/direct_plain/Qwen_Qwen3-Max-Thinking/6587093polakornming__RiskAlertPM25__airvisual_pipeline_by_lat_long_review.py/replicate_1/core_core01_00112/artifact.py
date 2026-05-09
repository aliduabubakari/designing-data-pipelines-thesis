from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import requests
import json
import os
import psycopg2
from psycopg2.extras import execute_values
from typing import Dict, Any, List, Optional

# Constants (adjust paths as needed for your environment)
CONFIG_FILE = "config/config.conf"
TMP_JSON_FILE = "/opt/airflow/data/tmp_airvisual.json"
MAPPING_POLLUTION_FILE = "/opt/airflow/config/mapping_main_pollution.json"
MAPPING_WEATHER_FILE = "/opt/airflow/config/mapping_weather_code.json"

# Parameters
PARAMS = {
    "CITY": "Salaya",
    "STATE": "Nakhon Pathom",
    "COUNTRY": "Thailand",
    "LATITUDE": "13.79059242",
    "LONGITUDE": "100.32622308"
}


@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly():
    """Fetch hourly air-quality data from AirVisual API and save to temp JSON file."""
    # Load API key from config file
    if not os.path.exists(CONFIG_FILE):
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")
    
    config = {}
    with open(CONFIG_FILE) as f:
        for line in f:
            if "=" in line:
                key, val = line.strip().split("=", 1)
                config[key] = val

    api_key = config.get("AIRVISUAL_API_KEY")
    if not api_key:
        raise ValueError("AIRVISUAL_API_KEY not found in config file")

    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "lat": PARAMS["LATITUDE"],
        "lon": PARAMS["LONGITUDE"],
        "key": api_key
    }

    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()

    os.makedirs(os.path.dirname(TMP_JSON_FILE), exist_ok=True)
    with open(TMP_JSON_FILE, "w") as f:
        json.dump(data, f)

    return TMP_JSON_FILE


@task
def read_data_airvisual(json_file_path: str) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    if not os.path.exists(json_file_path):
        raise FileNotFoundError(f"JSON file not found: {json_file_path}")

    with open(json_file_path) as f:
        data = json.load(f)

    # Basic validation: check expected structure
    if "status" not in data or data["status"] != "success":
        raise ValueError("Invalid AirVisual API response: status is not 'success'")
    if "data" not in data:
        raise ValueError("Invalid AirVisual API response: missing 'data' field")

    return data["data"]


@task
def load_data_airvisual_to_postgresql(
    validated_data: Dict[str, Any],
    json_file_path: str
) -> None:
    """Transform and load data into PostgreSQL fact and dimension tables."""
    # Load mapping files
    with open(MAPPING_POLLUTION_FILE) as f:
        pollution_mapping = json.load(f)
    with open(MAPPING_WEATHER_FILE) as f:
        weather_mapping = json.load(f)

    # Extract relevant fields
    city_data = validated_data
    location = {
        "city": city_data.get("city"),
        "state": city_data.get("state"),
        "country": city_data.get("country"),
        "latitude": float(PARAMS["LATITUDE"]),
        "longitude": float(PARAMS["LONGITUDE"])
    }

    current = city_data.get("current", {})
    weather = current.get("weather", {})
    pollution = current.get("pollution", {})

    # Dimension: DateTime
    dt_record = {
        "ts": current.get("ts"),
        "dt": current.get("ts")  # assuming ts is ISO string; adjust if needed
    }

    # Dimension: Location (use hash or natural key for deduplication)
    location_key = f"{location['city']}|{location['state']}|{location['country']}"

    # Dimension: Main Pollution
    main_pollution = pollution.get("mainus", "unknown")
    pollution_label = pollution_mapping.get(main_pollution, main_pollution)

    # Fact record
    fact_record = {
        "location_key": location_key,
        "ts": current.get("ts"),
        "aqius": pollution.get("aqius"),
        "mainus": main_pollution,
        "temp": weather.get("tp"),
        "pressure": weather.get("pr"),
        "humidity": weather.get("hu"),
        "wind_speed": weather.get("ws"),
        "wind_direction": weather.get("wd"),
        "weather_code": weather.get("ic"),
        "weather_label": weather_mapping.get(weather.get("ic"), weather.get("ic"))
    }

    # Connect to PostgreSQL (use environment variables or config in practice)
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=os.getenv("POSTGRES_DB", "airquality"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres")
    )

    try:
        with conn:
            with conn.cursor() as cur:
                # Insert or ignore DateTime
                cur.execute("""
                    INSERT INTO dimDateTimeTable (ts, dt)
                    VALUES (%(ts)s, %(dt)s)
                    ON CONFLICT (ts) DO NOTHING
                """, dt_record)

                # Insert or ignore Location
                cur.execute("""
                    INSERT INTO dimLocationTable (location_key, city, state, country, latitude, longitude)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (location_key) DO NOTHING
                """, (
                    location_key,
                    location["city"],
                    location["state"],
                    location["country"],
                    location["latitude"],
                    location["longitude"]
                ))

                # Insert or ignore Main Pollution
                cur.execute("""
                    INSERT INTO dimMainPollutionTable (pollutant_code, label)
                    VALUES (%s, %s)
                    ON CONFLICT (pollutant_code) DO NOTHING
                """, (main_pollution, pollution_label))

                # Insert fact (with duplicate guard on (location_key, ts))
                cur.execute("""
                    INSERT INTO factairvisualtable (
                        location_key, ts, aqius, mainus, temp, pressure,
                        humidity, wind_speed, wind_direction, weather_code, weather_label
                    )
                    VALUES (
                        %(location_key)s, %(ts)s, %(aqius)s, %(mainus)s, %(temp)s, %(pressure)s,
                        %(humidity)s, %(wind_speed)s, %(wind_direction)s, %(weather_code)s, %(weather_label)s
                    )
                    ON CONFLICT (location_key, ts) DO NOTHING
                """, fact_record)

    finally:
        conn.close()


@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """Fetch, validate, and load AirVisual air-quality data for a fixed location."""
    json_path = get_airvisual_data_hourly()
    validated = read_data_airvisual(json_path)
    load_data_airvisual_to_postgresql(validated, json_path)


if __name__ == "__main__":
    # For local execution
    airvisual_pipeline_lat_long_v1()

# Note: To schedule this flow, deploy it with a schedule using Prefect Cloud/Server,
# e.g., `prefect deployment build ... --cron "0 * * * *"` for hourly runs.