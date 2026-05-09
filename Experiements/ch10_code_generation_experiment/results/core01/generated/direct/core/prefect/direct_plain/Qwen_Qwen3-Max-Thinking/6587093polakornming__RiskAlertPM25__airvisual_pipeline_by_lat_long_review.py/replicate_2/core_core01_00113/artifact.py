from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import requests
import json
import os
import psycopg2
from psycopg2.extras import execute_values
from typing import Dict, Any, List, Tuple


@task(
    retries=2,
    retry_delay_seconds=300,  # 5 minutes
    cache_key_fn=task_input_hash,
    cache_expiration=timedelta(hours=1)
)
def get_airvisual_data_hourly(
    city: str = "Salaya",
    state: str = "Nakhon Pathom",
    country: str = "Thailand",
    latitude: str = "13.79059242",
    longitude: str = "100.32622308",
    config_path: str = "config/config.conf",
    output_path: str = "/opt/airflow/data/tmp_airvisual.json"
) -> str:
    # Load API key from config file
    api_key = None
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            for line in f:
                if line.startswith("AIRVISUAL_API_KEY"):
                    api_key = line.split("=")[1].strip()
                    break

    if not api_key:
        raise ValueError("AIRVISUAL_API_KEY not found in config file")

    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "lat": latitude,
        "lon": longitude,
        "key": api_key
    }

    response = requests.get(url, params=params)
    response.raise_for_status()

    data = response.json()

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    with open(output_path, "w") as f:
        json.dump(data, f)

    return output_path


@task
def read_data_airvisual(json_path: str) -> Dict[str, Any]:
    if not os.path.exists(json_path):
        raise FileNotFoundError(f"JSON file not found: {json_path}")

    with open(json_path, "r") as f:
        data = json.load(f)

    # Basic validation: check expected structure
    if "status" not in data or data["status"] != "success":
        raise ValueError("Invalid AirVisual API response: status is not 'success'")

    if "data" not in data:
        raise ValueError("Invalid AirVisual API response: missing 'data' field")

    return data["data"]


@task
def load_data_airvisual_to_postgresql(
    json_path: str,
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json",
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json"
) -> None:
    # Load mappings
    with open(pollution_mapping_path, "r") as f:
        pollution_mapping = json.load(f)

    with open(weather_mapping_path, "r") as f:
        weather_mapping = json.load(f)

    # Load raw data
    with open(json_path, "r") as f:
        raw_data = json.load(f)["data"]

    # Extract components
    location = raw_data["city"]
    state = raw_data["state"]
    country = raw_data["country"]
    coordinates = raw_data["location"]["coordinates"]
    timestamp = raw_data["current"]["pollution"]["ts"]
    aqius = raw_data["current"]["pollution"]["aqius"]
    mainus = raw_data["current"]["pollution"]["mainus"]
    tp = raw_data["current"]["weather"]["tp"]
    pr = raw_data["current"]["weather"]["pr"]
    hu = raw_data["current"]["weather"]["hu"]
    ws = raw_data["current"]["weather"]["ws"]
    wd = raw_data["current"]["weather"]["wd"]
    ic = raw_data["current"]["weather"]["ic"]

    # Map main pollution and weather code
    main_pollution_mapped = pollution_mapping.get(mainus, mainus)
    weather_code_mapped = weather_mapping.get(ic, ic)

    # Connect to PostgreSQL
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
                # Insert into dimLocationTable (with upsert to avoid duplicates)
                cur.execute("""
                    INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (city, state, country) DO NOTHING
                    RETURNING location_id;
                """, (location, state, country, coordinates[1], coordinates[0]))
                result = cur.fetchone()
                if result:
                    location_id = result[0]
                else:
                    cur.execute("""
                        SELECT location_id FROM dimLocationTable
                        WHERE city = %s AND state = %s AND country = %s;
                    """, (location, state, country))
                    location_id = cur.fetchone()[0]

                # Insert into dimDateTimeTable (with upsert)
                cur.execute("""
                    INSERT INTO dimDateTimeTable (timestamp)
                    VALUES (%s)
                    ON CONFLICT (timestamp) DO NOTHING
                    RETURNING datetime_id;
                """, (timestamp,))
                result = cur.fetchone()
                if result:
                    datetime_id = result[0]
                else:
                    cur.execute("""
                        SELECT datetime_id FROM dimDateTimeTable
                        WHERE timestamp = %s;
                    """, (timestamp,))
                    datetime_id = cur.fetchone()[0]

                # Insert into dimMainPollutionTable (with upsert)
                cur.execute("""
                    INSERT INTO dimMainPollutionTable (main_pollution_code, main_pollution_description)
                    VALUES (%s, %s)
                    ON CONFLICT (main_pollution_code) DO NOTHING
                    RETURNING pollution_id;
                """, (mainus, main_pollution_mapped))
                result = cur.fetchone()
                if result:
                    pollution_id = result[0]
                else:
                    cur.execute("""
                        SELECT pollution_id FROM dimMainPollutionTable
                        WHERE main_pollution_code = %s;
                    """, (mainus,))
                    pollution_id = cur.fetchone()[0]

                # Insert into factairvisualtable (with duplicate guard)
                cur.execute("""
                    INSERT INTO factairvisualtable (
                        location_id, datetime_id, pollution_id,
                        aqius, temperature, pressure, humidity, wind_speed, wind_direction, weather_code
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (location_id, datetime_id) DO NOTHING;
                """, (
                    location_id, datetime_id, pollution_id,
                    aqius, tp, pr, hu, ws, wd, weather_code_mapped
                ))
    finally:
        conn.close()


@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    json_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(json_path)
    load_data_airvisual_to_postgresql(json_path)


if __name__ == "__main__":
    # For local execution
    airvisual_pipeline_lat_long_v1()

    # Note: For scheduled runs, deploy this flow and configure a schedule via:
    # prefect deployment build ... --schedule "interval 3600"  (for hourly runs)
    # or use cron/CronSchedule as needed.