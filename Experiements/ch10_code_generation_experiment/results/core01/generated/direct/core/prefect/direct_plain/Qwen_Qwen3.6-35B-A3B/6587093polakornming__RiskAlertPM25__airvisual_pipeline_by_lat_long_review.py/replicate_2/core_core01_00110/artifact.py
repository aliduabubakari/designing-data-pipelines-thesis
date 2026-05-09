from prefect import flow, task
import os
import json
import logging
from pathlib import Path
from typing import Dict, Any

import requests
import psycopg2
from prefect import flow, task

logger = logging.getLogger(__name__)

# Scheduling Note: Schedule type and expression are unknown.
# When deploying, configure a cron or interval schedule via Prefect CLI or UI.
# Example: prefect deployment create ./pipeline.py:airvisual_pipeline_lat_long_v1 -q default -s "0 * * * *"

@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly(
    city: str = "Salaya",
    state: str = "Nakhon Pathom",
    country: str = "Thailand",
    latitude: float = 13.79059242,
    longitude: float = 100.32622308,
    config_path: str = "config/config.conf",
    output_path: str = "/opt/airflow/data/tmp_airvisual.json"
) -> str:
    """Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file."""
    api_key = os.getenv("AIRVISUAL_API_KEY", "your_api_key_here")
    base_url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "city": city,
        "state": state,
        "country": country,
        "lat": latitude,
        "lon": longitude,
        "key": api_key
    }

    logger.info(f"Fetching data from AirVisual API: {base_url}")
    response = requests.get(base_url, params=params, timeout=30)
    response.raise_for_status()

    output_file = Path(output_path)
    output_file.parent.mkdir(parents=True, exist_ok=True)
    with output_file.open("w", encoding="utf-8") as f:
        json.dump(response.json(), f, indent=2)

    logger.info(f"AirVisual data saved to {output_path}")
    return output_path

@task
def read_data_airvisual(input_path: str) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    input_file = Path(input_path)
    if not input_file.exists():
        raise FileNotFoundError(f"Input file not found: {input_path}")

    with input_file.open("r", encoding="utf-8") as f:
        data = json.load(f)

    if "data" not in data:
        raise ValueError("Invalid AirVisual API response structure: missing 'data' key.")

    logger.info("AirVisual JSON data validated successfully.")
    return data

@task
def load_data_airvisual_to_postgresql(
    json_data: Dict[str, Any],
    pollution_map_path: str = "/opt/airflow/config/mapping_main_pollution.json",
    weather_map_path: str = "/opt/airflow/config/mapping_weather_code.json",
    db_conn_str: str = "postgresql://user:password@localhost:5432/airvisual_db"
) -> None:
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    with open(pollution_map_path, "r") as f:
        pollution_map = json.load(f)
    with open(weather_map_path, "r") as f:
        weather_map = json.load(f)

    data = json_data.get("data", {})
    current = data.get("current", {})
    weather = current.get("weather", {})
    aqi_info = current.get("aqi", {})

    temp = weather.get("tp", 0)
    hum = weather.get("hu", 0)
    wind = weather.get("ws", 0)
    pres = weather.get("pr", 0)
    aqi_val = aqi_info.get("aqi", 0)
    main_pollution = aqi_info.get("main_pm", "pm25")
    city = data.get("city", "Unknown")
    state = data.get("state", "Unknown")
    country = data.get("country", "Unknown")
    timestamp = data.get("timezone", "UTC")

    weather_code = weather.get("ic", 0)
    mapped_weather = weather_map.get(str(weather_code), "unknown")
    mapped_pollution = pollution_map.get(main_pollution, "unknown")

    conn = psycopg2.connect(db_conn_str)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO dimLocationTable (city, state, country)
                VALUES (%s, %s, %s)
                ON CONFLICT (city, state, country) DO NOTHING;
            """, (city, state, country))

            cur.execute("""
                INSERT INTO dimMainPollutionTable (pollution_type, mapped_type)
                VALUES (%s, %s)
                ON CONFLICT (pollution_type) DO NOTHING;
            """, (main_pollution, mapped_pollution))

            cur.execute("""
                INSERT INTO dimDateTimeTable (timestamp, weather_code, mapped_weather)
                VALUES (%s, %s, %s)
                ON CONFLICT (timestamp) DO NOTHING;
            """, (timestamp, weather_code, mapped_weather))

            cur.execute("""
                INSERT INTO factairvisualtable
                    (city, state, country, timestamp, aqi, temperature, humidity, wind_speed, pressure,
                     pollution_type, mapped_pollution, mapped_weather)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (city, timestamp) DO NOTHING;
            """, (
                city, state, country, timestamp, aqi_val, temp, hum, wind, pres,
                main_pollution, mapped_pollution, mapped_weather
            ))

        conn.commit()
        logger.info("Successfully loaded transformed data into PostgreSQL.")
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        conn.close()

@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """
    Fetch hourly air-quality data from the AirVisual API for a fixed location,
    validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.
    """
    output_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(output_path)
    load_data_airvisual_to_postgresql(
        json_data=validated_data,
        pollution_map_path="/opt/airflow/config/mapping_main_pollution.json",
        weather_map_path="/opt/airflow/config/mapping_weather_code.json",
        db_conn_str=os.getenv("DB_CONN_STR", "postgresql://user:password@localhost:5432/airvisual_db")
    )

if __name__ == "__main__":
    airvisual_pipeline_lat_long_v1()