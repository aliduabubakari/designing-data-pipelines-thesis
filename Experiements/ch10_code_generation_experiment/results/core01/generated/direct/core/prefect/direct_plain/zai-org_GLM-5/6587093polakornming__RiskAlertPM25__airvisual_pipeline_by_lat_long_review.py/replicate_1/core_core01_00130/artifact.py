"""
AirVisual Lat/Long Review Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py
Name: airvisual_pipeline_lat_long_v1
Purpose: Fetch hourly air-quality data from the AirVisual API for a fixed location,
         validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.
"""

import json
import os
from datetime import datetime
from typing import Any, Dict

import psycopg2
import requests
from prefect import flow, task

# Configuration constants
CONFIG_FILE = "config/config.conf"
TEMP_JSON_PATH = "/opt/airflow/data/tmp_airvisual.json"
POLLUTION_MAPPING_PATH = "/opt/airflow/config/mapping_main_pollution.json"
WEATHER_MAPPING_PATH = "/opt/airflow/config/mapping_weather_code.json"

# API and location parameters
CITY = "Salaya"
STATE = "Nakhon Pathom"
COUNTRY = "Thailand"
LATITUDE = 13.79059242
LONGITUDE = 100.32622308


def load_config(config_path: str) -> Dict[str, str]:
    """Load configuration from file."""
    config = {}
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    config[key.strip()] = value.strip()
    return config


def get_postgres_connection():
    """Create and return a PostgreSQL database connection."""
    db_host = os.environ.get("POSTGRES_HOST", "localhost")
    db_port = os.environ.get("POSTGRES_PORT", "5432")
    db_name = os.environ.get("POSTGRES_DB", "airquality")
    db_user = os.environ.get("POSTGRES_USER", "airflow")
    db_password = os.environ.get("POSTGRES_PASSWORD", "")

    return psycopg2.connect(
        host=db_host,
        port=db_port,
        dbname=db_name,
        user=db_user,
        password=db_password,
    )


@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly(
    city: str = CITY,
    state: str = STATE,
    country: str = COUNTRY,
    latitude: float = LATITUDE,
    longitude: float = LONGITUDE,
) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist as temporary JSON file.

    Mechanism: http_request

    Returns:
        Path to the saved JSON file.
    """
    config = load_config(CONFIG_FILE)
    api_key = config.get("api_key", os.environ.get("AIRVISUAL_API_KEY", ""))

    if not api_key:
        raise ValueError("API key not found in config or environment variables")

    base_url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "lat": latitude,
        "lon": longitude,
        "key": api_key,
    }

    response = requests.get(base_url, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()

    output_dir = os.path.dirname(TEMP_JSON_PATH)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(TEMP_JSON_PATH, "w") as f:
        json.dump(data, f, indent=2)

    return TEMP_JSON_PATH


@task
def read_data_airvisual(json_path: str = TEMP_JSON_PATH) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.

    Args:
        json_path: Path to the JSON file to validate.

    Returns:
        Validated airvisual data dictionary.
    """
    if not os.path.exists(json_path):
        raise FileNotFoundError(f"JSON file not found: {json_path}")

    with open(json_path, "r") as f:
        data = json.load(f)

    if "status" not in data:
        raise ValueError("Invalid response: missing 'status' field")

    if data.get("status") != "success":
        raise ValueError(f"API returned non-success status: {data.get('status')}")

    if "data" not in data:
        raise ValueError("Invalid response: missing 'data' field")

    api_data = data["data"]

    required_keys = ["city", "state", "country", "location", "current"]
    for key in required_keys:
        if key not in api_data:
            raise ValueError(f"Missing required key in response: {key}")

    return data


@task
def load_data_airvisual_to_postgresql(
    validated_data: Dict[str, Any],
    pollution_mapping_path: str = POLLUTION_MAPPING_PATH,
    weather_mapping_path: str = WEATHER_MAPPING_PATH,
) -> Dict[str, int]:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.

    Mechanism: sql_query

    Args:
        validated_data: Validated API response data.
        pollution_mapping_path: Path to pollution mapping configuration.
        weather_mapping_path: Path to weather code mapping configuration.

    Returns:
        Dictionary with counts of inserted records per table.
    """
    pollution_mapping = {}
    if os.path.exists(pollution_mapping_path):
        with open(pollution_mapping_path, "r") as f:
            pollution_mapping = json.load(f)

    weather_mapping = {}
    if os.path.exists(weather_mapping_path):
        with open(weather_mapping_path, "r") as f:
            weather_mapping = json.load(f)

    api_data = validated_data["data"]
    location_data = api_data.get("location", {})
    current_data = api_data.get("current", {})
    pollution_data = current_data.get("pollution", {})
    weather_data = current_data.get("weather", {})

    conn = get_postgres_connection()

    inserted_counts = {
        "factairvisualtable": 0,
        "dimDateTimeTable": 0,
        "dimLocationTable": 0,
        "dimMainPollutionTable": 0,
    }

    try:
        cursor = conn.cursor()

        location_coords = location_data.get("coordinates", [])
        lat_value = location_coords[1] if len(location_coords) > 1 else None
        lon_value = location_coords[0] if len(location_coords) > 0 else None

        cursor.execute(
            """
            SELECT location_id FROM dimLocationTable
            WHERE city = %s AND state = %s AND country = %s
            """,
            (api_data.get("city"), api_data.get("state"), api_data.get("country")),
        )
        result = cursor.fetchone()

        if result:
            location_id = result[0]
        else:
            cursor.execute(
                """
                INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING location_id
                """,
                (
                    api_data.get("city"),
                    api_data.get("state"),
                    api_data.get("country"),
                    lat_value,
                    lon_value,
                ),
            )
            location_id = cursor.fetchone()[0]
            inserted_counts["dimLocationTable"] += 1

        timestamp_str = current_data.get("ts", datetime.utcnow().isoformat())
        if isinstance(timestamp_str, str):
            try:
                measurement_time = datetime.fromisoformat(
                    timestamp_str.replace("Z", "+00:00")
                )
            except ValueError:
                measurement_time = datetime.utcnow()
        else:
            measurement_time = datetime.utcnow()

        cursor.execute(
            """
            SELECT datetime_id FROM dimDateTimeTable
            WHERE measurement_time = %s
            """,
            (measurement_time,),
        )
        result = cursor.fetchone()

        if result:
            datetime_id = result[0]
        else:
            cursor.execute(
                """
                INSERT INTO dimDateTimeTable (measurement_time, year, month, day, hour)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING datetime_id
                """,
                (
                    measurement_time,
                    measurement_time.year,
                    measurement_time.month,
                    measurement_time.day,
                    measurement_time.hour,
                ),
            )
            datetime_id = cursor.fetchone()[0]
            inserted_counts["dimDateTimeTable"] += 1

        main_pollution = pollution_data.get(
            "mainus", pollution_data.get("maincn", "unknown")
        )
        aqi_us = pollution_data.get("aqius")
        aqi_cn = pollution_data.get("aqicn")

        cursor.execute(
            """
            SELECT pollution_id FROM dimMainPollutionTable
            WHERE main_pollutant = %s
            """,
            (main_pollution,),
        )
        result = cursor.fetchone()

        if result:
            pollution_id = result[0]
        else:
            cursor.execute(
                """
                INSERT INTO dimMainPollutionTable (main_pollutant, aqi_us, aqi_cn)
                VALUES (%s, %s, %s)
                RETURNING pollution_id
                """,
                (main_pollution, aqi_us, aqi_cn),
            )
            pollution_id = cursor.fetchone()[0]
            inserted_counts["dimMainPollutionTable"] += 1

        cursor.execute(
            """
            SELECT 1 FROM factairvisualtable
            WHERE location_id = %s AND datetime_id = %s
            """,
            (location_id, datetime_id),
        )

        if not cursor.fetchone():
            temperature = weather_data.get("tp")
            humidity = weather_data.get("hu")
            pressure = weather_data.get("pr")
            wind_speed = weather_data.get("ws")
            wind_direction = weather_data.get("wd")

            cursor.execute(
                """
                INSERT INTO factairvisualtable
                (location_id, datetime_id, pollution_id, temperature, humidity,
                 pressure, wind_speed, wind_direction)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    location_id,
                    datetime_id,
                    pollution_id,
                    temperature,
                    humidity,
                    pressure,
                    wind_speed,
                    wind_direction,
                ),
            )
            inserted_counts["factairvisualtable"] += 1

        conn.commit()

    finally:
        conn.close()

    return inserted_counts


@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """
    AirVisual Lat/Long Review Pipeline.

    Fetches hourly air-quality data from the AirVisual API for a fixed location,
    validates the JSON payload, and loads transformed facts and dimensions into PostgreSQL.

    Note: For deployment scheduling, use:
    prefect deployment build pipeline.py:airvisual_pipeline_lat_long_v1 -n "hourly-airvisual" --cron "0 * * * *"
    """
    json_path = get_airvisual_data_hourly()

    validated_data = read_data_airvisual(json_path)

    result = load_data_airvisual_to_postgresql(validated_data)

    return result


if __name__ == "__main__":
    airvisual_pipeline_lat_long_v1()