import json
import os
import time
from typing import Any, Dict

import requests
from dagster import job, op, RetryPolicy


@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300)  # 5 minutes = 300 seconds
)
def get_airvisual_data_hourly(context) -> str:
    # Load config from file
    config_path = "config/config.conf"
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Config file not found: {config_path}")

    config = {}
    with open(config_path) as f:
        for line in f:
            if "=" in line:
                key, val = line.strip().split("=", 1)
                config[key] = val

    # API parameters
    params = {
        "lat": config.get("LATITUDE", "13.79059242"),
        "lon": config.get("LONGITUDE", "100.32622308"),
        "key": config.get("AIRVISUAL_API_KEY"),
    }

    response = requests.get("http://api.airvisual.com/v2/nearest_city", params=params)
    response.raise_for_status()

    data = response.json()
    output_path = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(data, f)

    return output_path


@op
def read_data_airvisual(context, json_path: str) -> Dict[str, Any]:
    if not os.path.exists(json_path):
        raise FileNotFoundError(f"JSON data file not found: {json_path}")

    with open(json_path) as f:
        data = json.load(f)

    # Basic validation: check expected structure
    if "data" not in data or "city" not in data["data"]:
        raise ValueError("Invalid AirVisual API response structure")

    return data


@op
def load_data_airvisual_to_postgresql(
    context,
    validated_data: Dict[str, Any],
) -> None:
    # Load mapping files
    pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"

    with open(pollution_mapping_path) as f:
        pollution_mapping = json.load(f)
    with open(weather_mapping_path) as f:
        weather_mapping = json.load(f)

    # Simulate database connection and upsert logic
    # In real implementation, use a PostgreSQL resource (e.g., with psycopg2 or SQLAlchemy)
    # Here we just log the intent

    context.log.info("Preparing to load data into PostgreSQL tables...")

    # Extract relevant parts
    city_data = validated_data["data"]
    location = {
        "city": city_data["city"],
        "state": city_data["state"],
        "country": city_data["country"],
        "latitude": city_data["location"]["coordinates"][1],
        "longitude": city_data["location"]["coordinates"][0],
    }

    dt_info = city_data["current"]["weather"]
    datetime_record = {
        "ts": city_data["current"]["pollution"]["ts"],
        "timezone": city_data["current"]["weather"]["timezone"],
        "hour": dt_info["hu"],
    }

    pollution = city_data["current"]["pollution"]
    main_pollution = {
        "aqius": pollution["aqius"],
        "mainus": pollution["mainus"],
        "aqicn": pollution["aqicn"],
        "maincn": pollution["maincn"],
    }

    # Apply mappings (example)
    mapped_mainus = pollution_mapping.get(main_pollution["mainus"], main_pollution["mainus"])
    mapped_maincn = pollution_mapping.get(main_pollution["maincn"], main_pollution["maincn"])

    # Simulate upsert logic to avoid duplicates (e.g., by ts + location)
    context.log.info(
        f"Upserting records for {location['city']}, {location['country']} at {datetime_record['ts']}"
    )

    # In real code: execute SQL INSERT ... ON CONFLICT ...
    # Tables: factairvisualtable, dimDateTimeTable, dimLocationTable, dimMainPollutionTable

    context.log.info("Data load completed.")


@job
def airvisual_pipeline_lat_long_v1():
    json_path = get_airvisual_data_hourly()
    validated = read_data_airvisual(json_path)
    load_data_airvisual_to_postgresql(validated)


if __name__ == "__main__":
    airvisual_pipeline_lat_long_v1.execute_in_process()