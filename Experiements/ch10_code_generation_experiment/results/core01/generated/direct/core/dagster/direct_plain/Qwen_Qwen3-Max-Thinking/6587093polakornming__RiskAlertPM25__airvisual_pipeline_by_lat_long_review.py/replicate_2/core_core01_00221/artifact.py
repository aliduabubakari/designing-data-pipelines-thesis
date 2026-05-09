import json
import os
import time
from typing import Any, Dict

import requests
from dagster import job, op, RetryPolicy


@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300)  # 5 minutes
)
def get_airvisual_data_hourly(context) -> str:
    config_path = "config/config.conf"
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Config file not found: {config_path}")

    # Load config (simple key=value format assumed)
    config = {}
    with open(config_path) as f:
        for line in f:
            if "=" in line:
                key, val = line.strip().split("=", 1)
                config[key] = val

    api_key = config.get("AIRVISUAL_API_KEY")
    if not api_key:
        raise ValueError("AIRVISUAL_API_KEY not found in config")

    params = {
        "lat": "13.79059242",
        "lon": "100.32622308",
        "key": api_key,
    }

    response = requests.get("http://api.airvisual.com/v2/nearest_city", params=params)
    response.raise_for_status()

    data = response.json()
    tmp_path = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(tmp_path), exist_ok=True)
    with open(tmp_path, "w") as f:
        json.dump(data, f)

    return tmp_path


@op
def read_data_airvisual(context, tmp_json_path: str) -> Dict[str, Any]:
    if not os.path.exists(tmp_json_path):
        raise FileNotFoundError(f"Temporary JSON file not found: {tmp_json_path}")

    with open(tmp_json_path) as f:
        data = json.load(f)

    # Basic validation: check expected structure
    if "status" not in data or data["status"] != "success":
        raise ValueError("Invalid AirVisual API response: status not 'success'")

    if "data" not in data:
        raise ValueError("Invalid AirVisual API response: missing 'data' field")

    return data


@op
def load_data_airvisual_to_postgresql(
    context,
    validated_data: Dict[str, Any],
) -> None:
    import psycopg2
    from psycopg2.extras import execute_values

    # Load mapping files
    pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"

    with open(pollution_mapping_path) as f:
        pollution_mapping = json.load(f)
    with open(weather_mapping_path) as f:
        weather_mapping = json.load(f)

    # Extract relevant data
    air_data = validated_data["data"]
    city = air_data["city"]
    state = air_data["state"]
    country = air_data["country"]
    location = air_data["location"]
    current = air_data["current"]

    # Prepare dimension data
    dt = current["pollution"]["ts"]
    weather_code = current["weather"].get("ic", "unknown")
    main_pollution = current["pollution"].get("mainus", "unknown")

    # Map codes
    mapped_pollution = pollution_mapping.get(main_pollution, main_pollution)
    mapped_weather = weather_mapping.get(weather_code, weather_code)

    # Connect to PostgreSQL (using env vars or defaults)
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "airquality"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres"),
    )

    try:
        with conn:
            with conn.cursor() as cur:
                # Insert or get DateTime ID
                cur.execute(
                    """
                    INSERT INTO dimDateTimeTable (datetime_value)
                    VALUES (%s)
                    ON CONFLICT (datetime_value) DO NOTHING
                    RETURNING id;
                    """,
                    (dt,),
                )
                result = cur.fetchone()
                if result:
                    datetime_id = result[0]
                else:
                    cur.execute(
                        "SELECT id FROM dimDateTimeTable WHERE datetime_value = %s;",
                        (dt,),
                    )
                    datetime_id = cur.fetchone()[0]

                # Insert or get Location ID
                cur.execute(
                    """
                    INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (city, state, country) DO NOTHING
                    RETURNING id;
                    """,
                    (city, state, country, location["coordinates"][1], location["coordinates"][0]),
                )
                result = cur.fetchone()
                if result:
                    location_id = result[0]
                else:
                    cur.execute(
                        """
                        SELECT id FROM dimLocationTable
                        WHERE city = %s AND state = %s AND country = %s;
                        """,
                        (city, state, country),
                    )
                    location_id = cur.fetchone()[0]

                # Insert or get MainPollution ID
                cur.execute(
                    """
                    INSERT INTO dimMainPollutionTable (pollution_code, pollution_description)
                    VALUES (%s, %s)
                    ON CONFLICT (pollution_code) DO NOTHING
                    RETURNING id;
                    """,
                    (main_pollution, mapped_pollution),
                )
                result = cur.fetchone()
                if result:
                    pollution_id = result[0]
                else:
                    cur.execute(
                        "SELECT id FROM dimMainPollutionTable WHERE pollution_code = %s;",
                        (main_pollution,),
                    )
                    pollution_id = cur.fetchone()[0]

                # Insert fact record (with duplicate guard)
                cur.execute(
                    """
                    INSERT INTO factairvisualtable (
                        datetime_id, location_id, main_pollution_id,
                        aqius, aqicn, temperature, pressure, humidity, wind_speed, wind_direction
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING;
                    """,
                    (
                        datetime_id,
                        location_id,
                        pollution_id,
                        current["pollution"]["aqius"],
                        current["pollution"]["aqicn"],
                        current["weather"].get("tp"),
                        current["weather"].get("pr"),
                        current["weather"].get("hu"),
                        current["weather"].get("ws"),
                        current["weather"].get("wd"),
                    ),
                )
    finally:
        conn.close()


@job
def airvisual_pipeline_lat_long_v1():
    tmp_path = get_airvisual_data_hourly()
    validated = read_data_airvisual(tmp_path)
    load_data_airvisual_to_postgresql(validated)


if __name__ == "__main__":
    airvisual_pipeline_lat_long_v1.execute_in_process()