import json
import os
import requests
from prefect import flow, task
from sqlalchemy import create_engine, text

# Configuration defaults (override via environment variables in production)
API_KEY = os.getenv("AIRVISUAL_API_KEY", "your_api_key_here")
DB_CONNECTION_STRING = os.getenv("POSTGRES_CONN", "postgresql://user:password@localhost:5432/airvisual_db")
CONFIG_PATH = "config/config.conf"
TMP_JSON_PATH = "/opt/airflow/data/tmp_airvisual.json"
MAPPING_POLLUTION_PATH = "/opt/airflow/config/mapping_main_pollution.json"
MAPPING_WEATHER_PATH = "/opt/airflow/config/mapping_weather_code.json"


@task(retries=2, retry_delay_seconds=300)
def fetch_airvisual_data():
    """
    Mechanism: http_request
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
    """
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "city": "Salaya",
        "state": "Nakhon Pathom",
        "country": "Thailand",
        "lat": 13.79059242,
        "lon": 100.32622308,
        "key": API_KEY
    }
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()

    os.makedirs(os.path.dirname(TMP_JSON_PATH), exist_ok=True)
    with open(TMP_JSON_PATH, "w") as f:
        json.dump(data, f, indent=2)
        
    return TMP_JSON_PATH


@task
def validate_airvisual_json(file_path):
    """
    Mechanism: python_callable (file read & validation)
    Read and validate the downloaded JSON data structure.
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Temporary JSON file not found at {file_path}")

    with open(file_path, "r") as f:
        data = json.load(f)

    if "data" not in data or "status" not in data:
        raise ValueError("Invalid AirVisual API response structure. Missing 'data' or 'status' keys.")

    return data


@task
def load_airvisual_to_postgresql(json_data, pollution_mapping_path, weather_mapping_path):
    """
    Mechanism: sql_query
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    Includes duplicate-check behavior via ON CONFLICT DO NOTHING.
    """
    engine = create_engine(DB_CONNECTION_STRING)

    with open(pollution_mapping_path, "r") as f:
        pollution_map = json.load(f)
    with open(weather_mapping_path, "r") as f:
        weather_map = json.load(f)

    api_data = json_data.get("data", {})
    current = api_data.get("current", {})
    weather = current.get("weather", {})
    main_pollution = current.get("main", {})

    # Extract values with safe defaults
    city = current.get("city", "")
    state = current.get("state", "")
    country = current.get("country", "")
    lat = current.get("coordinates", {}).get("lat", 0.0)
    lon = current.get("coordinates", {}).get("lon", 0.0)
    ts = current.get("ts", 0)
    aqi = main_pollution.get("aqi", 0)
    pm25 = main_pollution.get("pm25", 0.0)
    pm10 = main_pollution.get("pm10", 0.0)
    temp = weather.get("temp", 0.0)
    humidity = weather.get("hum", 0)
    pressure = weather.get("press", 0.0)
    wind_speed = weather.get("ws", 0.0)
    weather_code = weather.get("ic", "")
    pollution_level = pollution_map.get(str(aqi), "Unknown")

    with engine.begin() as conn:
        # Create tables if they do not exist
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dimLocationTable (
                id SERIAL PRIMARY KEY, city VARCHAR UNIQUE, state VARCHAR, country VARCHAR, latitude FLOAT, longitude FLOAT
            )
        """))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dimDateTimeTable (
                id SERIAL PRIMARY KEY, timestamp BIGINT UNIQUE, date DATE
            )
        """))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dimMainPollutionTable (
                id SERIAL PRIMARY KEY, aqi INT UNIQUE, pm25 FLOAT, pm10 FLOAT, pollution_level VARCHAR
            )
        """))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS factairvisualtable (
                id SERIAL PRIMARY KEY, timestamp BIGINT, city VARCHAR, state VARCHAR, country VARCHAR,
                latitude FLOAT, longitude FLOAT, aqi INT, pm25 FLOAT, pm10 FLOAT, temp FLOAT,
                humidity INT, pressure FLOAT, wind_speed FLOAT, weather_code VARCHAR
            )
        """))

        # Insert dimensions with duplicate checks
        conn.execute(text("""
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (:city, :state, :country, :lat, :lon)
            ON CONFLICT (city) DO NOTHING
        """), {"city": city, "state": state, "country": country, "lat": lat, "lon": lon})

        conn.execute(text("""
            INSERT INTO dimDateTimeTable (timestamp, date)
            VALUES (:ts, :dt)
            ON CONFLICT (timestamp) DO NOTHING
        """), {"ts": ts, "dt": ts})

        conn.execute(text("""
            INSERT INTO dimMainPollutionTable (aqi, pm25, pm10, pollution_level)
            VALUES (:aqi, :pm25, :pm10, :level)
            ON CONFLICT (aqi) DO NOTHING
        """), {"aqi": aqi, "pm25": pm25, "pm10": pm10, "level": pollution_level})

        # Insert fact record
        conn.execute(text("""
            INSERT INTO factairvisualtable (timestamp, city, state, country, latitude, longitude, aqi, pm25, pm10, temp, humidity, pressure, wind_speed, weather_code)
            VALUES (:ts, :city, :state, :country, :lat, :lon, :aqi, :pm25, :pm10, :temp, :hum, :press, :ws, :ic)
        """), {
            "ts": ts, "city": city, "state": state, "country": country, "lat": lat, "lon": lon,
            "aqi": aqi, "pm25": pm25, "pm10": pm10, "temp": temp, "hum": humidity,
            "press": pressure, "ws": wind_speed, "ic": weather_code
        })

    return "Successfully loaded data into PostgreSQL."


@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline():
    """
    Fetch hourly air-quality data from the AirVisual API for a fixed location,
    validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.
    
    Note: Schedule this flow via Prefect CLI (`prefect deployment create`) or UI
    with a cron expression or interval as needed.
    """
    json_path = fetch_airvisual_data()
    validated_data = validate_airvisual_json(json_path)
    load_airvisual_to_postgresql(validated_data, MAPPING_POLLUTION_PATH, MAPPING_WEATHER_PATH)


if __name__ == "__main__":
    airvisual_pipeline()