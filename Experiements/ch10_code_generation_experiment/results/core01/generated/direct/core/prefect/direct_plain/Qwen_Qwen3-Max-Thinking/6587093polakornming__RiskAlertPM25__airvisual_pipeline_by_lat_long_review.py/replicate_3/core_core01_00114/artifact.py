from prefect import flow, task
import requests
import json
import os
import time
from datetime import timedelta
import psycopg2
from psycopg2.extras import execute_values


@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly():
    # Load config (minimal safe default if file missing)
    config_path = "config/config.conf"
    params = {
        "CITY": "Salaya",
        "STATE": "Nakhon Pathom",
        "COUNTRY": "Thailand",
        "LATITUDE": "13.79059242",
        "LONGITUDE": "100.32622308"
    }
    if os.path.exists(config_path):
        with open(config_path) as f:
            for line in f:
                if "=" in line:
                    key, val = line.strip().split("=", 1)
                    params[key] = val

    api_key = os.getenv("AIRVISUAL_API_KEY", "YOUR_API_KEY")
    url = "http://api.airvisual.com/v2/nearest_city"
    payload = {
        "lat": params["LATITUDE"],
        "lon": params["LONGITUDE"],
        "key": api_key
    }

    response = requests.get(url, params=payload)
    response.raise_for_status()
    data = response.json()

    os.makedirs("/opt/airflow/data", exist_ok=True)
    tmp_path = "/opt/airflow/data/tmp_airvisual.json"
    with open(tmp_path, "w") as f:
        json.dump(data, f)
    return tmp_path


@task
def read_data_airvisual(tmp_json_path: str):
    with open(tmp_json_path) as f:
        data = json.load(f)

    # Basic validation
    if "status" not in data or data["status"] != "success":
        raise ValueError("Invalid AirVisual API response")
    if "data" not in data:
        raise ValueError("Missing 'data' in response")

    return data["data"]


@task
def load_data_airvisual_to_postgresql(validated_data: dict):
    # Load mappings
    def load_mapping(path):
        if os.path.exists(path):
            with open(path) as f:
                return json.load(f)
        return {}

    pollution_map = load_mapping("/opt/airflow/config/mapping_main_pollution.json")
    weather_map = load_mapping("/opt/airflow/config/mapping_weather_code.json")

    # Extract values
    city = validated_data.get("city")
    state = validated_data.get("state")
    country = validated_data.get("country")
    location = (validated_data.get("location", {}).get("coordinates", [None, None]))
    ts = validated_data.get("current", {}).get("pollution", {}).get("ts")
    aqius = validated_data.get("current", {}).get("pollution", {}).get("aqius")
    mainus = validated_data.get("current", {}).get("pollution", {}).get("mainus")
    tp = validated_data.get("current", {}).get("weather", {}).get("tp")
    pr = validated_data.get("current", {}).get("weather", {}).get("pr")
    hu = validated_data.get("current", {}).get("weather", {}).get("hu")
    ws = validated_data.get("current", {}).get("weather", {}).get("ws")
    wd = validated_data.get("current", {}).get("weather", {}).get("wd")
    ic = validated_data.get("current", {}).get("weather", {}).get("ic")

    # Normalize
    main_pollution_norm = pollution_map.get(str(mainus), "unknown")
    weather_code_norm = weather_map.get(ic, "unknown")

    # DB connection (use environment variables in practice)
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=os.getenv("POSTGRES_DB", "airquality"),
        user=os.getenv("POSTGRES_USER", "user"),
        password=os.getenv("POSTGRES_PASSWORD", "password")
    )

    try:
        with conn:
            with conn.cursor() as cur:
                # dimDateTimeTable
                cur.execute("""
                    INSERT INTO dimDateTimeTable (datetime_id, full_datetime)
                    VALUES (%s, %s)
                    ON CONFLICT (datetime_id) DO NOTHING
                """, (ts, ts))

                # dimLocationTable
                location_key = f"{city}_{state}_{country}"
                cur.execute("""
                    INSERT INTO dimLocationTable (location_key, city, state, country, latitude, longitude)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (location_key) DO NOTHING
                """, (location_key, city, state, country, location[1], location[0]))

                # dimMainPollutionTable
                cur.execute("""
                    INSERT INTO dimMainPollutionTable (main_pollution_id, main_pollution_desc)
                    VALUES (%s, %s)
                    ON CONFLICT (main_pollution_id) DO NOTHING
                """, (mainus, main_pollution_norm))

                # factairvisualtable
                cur.execute("""
                    INSERT INTO factairvisualtable (
                        datetime_id, location_key, aqius, main_pollution_id,
                        temperature, pressure, humidity, wind_speed, wind_direction, weather_code
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING
                """, (
                    ts, location_key, aqius, mainus,
                    tp, pr, hu, ws, wd, weather_code_norm
                ))
    finally:
        conn.close()


@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    tmp_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(tmp_path)
    load_data_airvisual_to_postgresql(validated_data)


if __name__ == "__main__":
    # For scheduling, deploy with: prefect deployment build ... --cron "0 * * * *"
    airvisual_pipeline_lat_long_v1()