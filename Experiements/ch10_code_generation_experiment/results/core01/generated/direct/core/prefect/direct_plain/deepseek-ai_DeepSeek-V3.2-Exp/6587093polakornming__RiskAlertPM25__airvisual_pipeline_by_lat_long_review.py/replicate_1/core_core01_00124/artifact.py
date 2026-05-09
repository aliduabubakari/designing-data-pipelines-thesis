import asyncio
import json
import os
from typing import Any, Dict, List, Optional

import requests
from prefect import flow, task
from prefect_sqlalchemy import SqlAlchemyConnector
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError


@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly(
    config_path: str = "config/config.conf",
    output_path: str = "/opt/airflow/data/tmp_airvisual.json",
) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    # Load configuration
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    config = {}
    with open(config_path, "r") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#"):
                if "=" in line:
                    key, value = line.split("=", 1)
                    config[key.strip()] = value.strip()

    api_key = config.get("API_KEY")
    if not api_key:
        raise ValueError("API_KEY not found in configuration file")

    # API parameters
    params = {
        "lat": "13.79059242",
        "lon": "100.32622308",
        "key": api_key,
    }

    # Make HTTP request
    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params)
    response.raise_for_status()

    data = response.json()

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    # Write JSON to file
    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)

    return output_path


@task
def read_data_airvisual(
    input_path: str = "/opt/airflow/data/tmp_airvisual.json",
) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.
    """
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")

    with open(input_path, "r") as f:
        data = json.load(f)

    # Basic validation of expected structure
    if "status" not in data:
        raise ValueError("Missing 'status' field in API response")
    if data.get("status") != "success":
        raise ValueError(f"API returned non-success status: {data.get('status')}")
    if "data" not in data:
        raise ValueError("Missing 'data' field in API response")

    return data


@task
def load_data_airvisual_to_postgresql(
    validated_data: Dict[str, Any],
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json",
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json",
) -> Dict[str, int]:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    # Load mapping files
    if not os.path.exists(pollution_mapping_path):
        raise FileNotFoundError(f"Pollution mapping file not found: {pollution_mapping_path}")
    if not os.path.exists(weather_mapping_path):
        raise FileNotFoundError(f"Weather mapping file not found: {weather_mapping_path}")

    with open(pollution_mapping_path, "r") as f:
        pollution_mapping = json.load(f)
    with open(weather_mapping_path, "r") as f:
        weather_mapping = json.load(f)

    # Extract data
    data = validated_data.get("data", {})
    current = data.get("current", {})
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})

    # Transform data
    location_data = data.get("city", "Unknown")
    ts = pollution.get("ts", "")
    aqius = pollution.get("aqius", 0)
    mainus = pollution.get("mainus", "Unknown")
    temperature = weather.get("tp", 0)
    humidity = weather.get("hu", 0)
    wind_speed = weather.get("ws", 0)
    weather_code = weather.get("ic", "Unknown")

    # Map pollution and weather codes
    pollution_description = pollution_mapping.get(mainus, "Unknown")
    weather_description = weather_mapping.get(weather_code, "Unknown")

    # Database connection
    connection_block = SqlAlchemyConnector.load("postgres-conn")
    with connection_block.get_connection(begin=False) as conn:
        # Insert dimLocationTable
        location_query = text(
            """
            INSERT INTO "dimLocationTable" (city, state, country, latitude, longitude)
            VALUES (:city, :state, :country, :latitude, :longitude)
            ON CONFLICT (city, state, country) DO UPDATE SET
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude
            RETURNING location_id
            """
        )
        location_params = {
            "city": location_data,
            "state": "Nakhon Pathom",
            "country": "Thailand",
            "latitude": 13.79059242,
            "longitude": 100.32622308,
        }
        location_result = conn.execute(location_query, location_params)
        location_id = location_result.scalar()

        # Insert dimDateTimeTable
        datetime_query = text(
            """
            INSERT INTO "dimDateTimeTable" (timestamp, hour, day, month, year)
            VALUES (:timestamp, EXTRACT(HOUR FROM :timestamp), EXTRACT(DAY FROM :timestamp),
                    EXTRACT(MONTH FROM :timestamp), EXTRACT(YEAR FROM :timestamp))
            ON CONFLICT (timestamp) DO NOTHING
            RETURNING datetime_id
            """
        )
        datetime_params = {"timestamp": ts}
        datetime_result = conn.execute(datetime_query, datetime_params)
        datetime_id = datetime_result.scalar()
        if datetime_id is None:
            # If conflict, fetch existing ID
            fetch_query = text('SELECT datetime_id FROM "dimDateTimeTable" WHERE timestamp = :timestamp')
            datetime_result = conn.execute(fetch_query, datetime_params)
            datetime_id = datetime_result.scalar()

        # Insert dimMainPollutionTable
        pollution_query = text(
            """
            INSERT INTO "dimMainPollutionTable" (pollution_code, pollution_description)
            VALUES (:pollution_code, :pollution_description)
            ON CONFLICT (pollution_code) DO UPDATE SET
                pollution_description = EXCLUDED.pollution_description
            RETURNING pollution_id
            """
        )
        pollution_params = {
            "pollution_code": mainus,
            "pollution_description": pollution_description,
        }
        pollution_result = conn.execute(pollution_query, pollution_params)
        pollution_id = pollution_result.scalar()

        # Insert factairvisualtable with duplicate check
        fact_query = text(
            """
            INSERT INTO factairvisualtable (
                location_id, datetime_id, pollution_id, aqi_us, temperature,
                humidity, wind_speed, weather_code, weather_description
            )
            VALUES (
                :location_id, :datetime_id, :pollution_id, :aqi_us, :temperature,
                :humidity, :wind_speed, :weather_code, :weather_description
            )
            ON CONFLICT (location_id, datetime_id) DO NOTHING
            RETURNING fact_id
            """
        )
        fact_params = {
            "location_id": location_id,
            "datetime_id": datetime_id,
            "pollution_id": pollution_id,
            "aqi_us": aqius,
            "temperature": temperature,
            "humidity": humidity,
            "wind_speed": wind_speed,
            "weather_code": weather_code,
            "weather_description": weather_description,
        }
        fact_result = conn.execute(fact_query, fact_params)
        fact_id = fact_result.scalar()

        conn.commit()

    return {
        "fact_id": fact_id,
        "location_id": location_id,
        "datetime_id": datetime_id,
        "pollution_id": pollution_id,
    }


@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """
    Fetch hourly air-quality data from the AirVisual API for a fixed location,
    validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.
    """
    # Step 1: Fetch data from API
    json_file_path = get_airvisual_data_hourly()

    # Step 2: Read and validate data
    validated_data = read_data_airvisual(json_file_path)

    # Step 3: Load data into PostgreSQL
    load_results = load_data_airvisual_to_postgresql(validated_data)

    return load_results


if __name__ == "__main__":
    # Schedule deployment would be configured via Prefect CLI or UI
    # Example: prefect deployment create ./this_module.py:airvisual_pipeline_lat_long_v1 --cron "0 * * * *"
    airvisual_pipeline_lat_long_v1()