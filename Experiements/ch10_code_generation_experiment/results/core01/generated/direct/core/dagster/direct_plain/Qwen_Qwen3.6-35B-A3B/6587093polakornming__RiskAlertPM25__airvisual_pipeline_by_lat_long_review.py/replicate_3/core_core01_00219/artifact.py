import os
import json
import requests
import psycopg2
from dagster import op, job, resource, In, Config, Field, RetryPolicy

# --- Configuration Schemas ---
class AirVisualConfig(Config):
    api_key: str = Field(default="demo_key", description="AirVisual API Key")
    city: str = Field(default="Salaya")
    state: str = Field(default="Nakhon Pathom")
    country: str = Field(default="Thailand")
    latitude: float = Field(default=13.79059242)
    longitude: float = Field(default=100.32622308)
    output_path: str = Field(default="/opt/airflow/data/tmp_airvisual.json")
    pollution_mapping_path: str = Field(default="/opt/airflow/config/mapping_main_pollution.json")
    weather_mapping_path: str = Field(default="/opt/airflow/config/mapping_weather_code.json")

class DbConfig(Config):
    host: str = Field(default="localhost")
    port: int = Field(default=5432)
    dbname: str = Field(default="airvisual_db")
    user: str = Field(default="postgres")
    password: str = Field(default="postgres")

# --- Resources ---
@resource
def postgres_resource(init_context):
    cfg = init_context.resource_config
    conn = psycopg2.connect(
        host=cfg["host"],
        port=cfg["port"],
        dbname=cfg["dbname"],
        user=cfg["user"],
        password=cfg["password"]
    )
    try:
        yield conn
    finally:
        conn.close()

# --- Ops ---
@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300),
    config_schema=AirVisualConfig
)
def get_airvisual_data_hourly(context):
    # Mechanism: http_request
    cfg = context.op_config
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "city": cfg["city"],
        "state": cfg["state"],
        "country": cfg["country"],
        "lat": cfg["latitude"],
        "lon": cfg["longitude"],
        "key": cfg["api_key"]
    }
    context.log.info(f"Fetching data from AirVisual API: {url}")
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()
    output_path = cfg["output_path"]
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)
    context.log.info(f"Successfully saved AirVisual data to {output_path}")
    return data

@op(config_schema=AirVisualConfig)
def read_data_airvisual(context):
    # Mechanism: filesystem
    cfg = context.op_config
    input_path = cfg["output_path"]
    context.log.info(f"Reading data from {input_path}")

    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Temporary JSON file not found at {input_path}")

    with open(input_path, "r") as f:
        data = json.load(f)

    if "data" not in data:
        raise ValueError("Invalid AirVisual JSON payload: missing 'data' key")

    context.log.info("Successfully validated AirVisual JSON payload")
    return data

@op(
    config_schema=AirVisualConfig,
    ins={"validated_data": In()}
)
def load_data_airvisual_to_postgresql(context, validated_data):
    # Mechanism: sql_query
    cfg = context.op_config
    db_conn = context.resources.postgres

    with open(cfg["pollution_mapping_path"], "r") as f:
        pollution_map = json.load(f)
    with open(cfg["weather_mapping_path"], "r") as f:
        weather_map = json.load(f)

    context.log.info("Loading transformed data into PostgreSQL...")

    air_data = validated_data.get("data", {})
    current = air_data.get("current", {})
    weather = current.get("weather", {})
    main_pollution = current.get("main", {})

    dim_location = {
        "city": cfg["city"],
        "state": cfg["state"],
        "country": cfg["country"],
        "latitude": cfg["latitude"],
        "longitude": cfg["longitude"]
    }
    dim_datetime = {
        "timestamp": current.get("ts", 0),
        "datetime_str": current.get("dt", "")
    }
    dim_main_pollution = {
        "aqi": main_pollution.get("aqi", 0),
        "main_pollutant": main_pollution.get("main", "unknown"),
        "pollution_map": json.dumps(pollution_map)
    }
    dim_weather = {
        "temp": weather.get("t", 0),
        "humidity": weather.get("h", 0),
        "pressure": weather.get("p", 0),
        "weather_code": weather.get("ic", ""),
        "weather_map": json.dumps(weather_map)
    }
    fact_airvisual = {
        "aqi": main_pollution.get("aqi", 0),
        "main_pollutant": main_pollution.get("main", "unknown"),
        "temp": weather.get("t", 0),
        "humidity": weather.get("h", 0),
        "pressure": weather.get("p", 0),
        "timestamp": current.get("ts", 0)
    }

    cur = db_conn.cursor()
    try:
        cur.execute("""
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (city, state, country) DO NOTHING
        """, (dim_location["city"], dim_location["state"], dim_location["country"],
              dim_location["latitude"], dim_location["longitude"]))

        cur.execute("""
            INSERT INTO dimDateTimeTable (timestamp, datetime_str)
            VALUES (%s, %s)
            ON CONFLICT (timestamp) DO NOTHING
        """, (dim_datetime["timestamp"], dim_datetime["datetime_str"]))

        cur.execute("""
            INSERT INTO dimMainPollutionTable (aqi, main_pollutant, pollution_map)
            VALUES (%s, %s, %s)
            ON CONFLICT (aqi, main_pollutant) DO NOTHING
        """, (dim_main_pollution["aqi"], dim_main_pollution["main_pollutant"],
              dim_main_pollution["pollution_map"]))

        cur.execute("""
            INSERT INTO dimWeatherTable (temp, humidity, pressure, weather_code, weather_map)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (weather_code) DO NOTHING
        """, (dim_weather["temp"], dim_weather["humidity"], dim_weather["pressure"],
              dim_weather["weather_code"], dim_weather["weather_map"]))

        cur.execute("""
            INSERT INTO factairvisualtable (aqi, main_pollutant, temp, humidity, pressure, timestamp)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (timestamp, city, state, country) DO NOTHING
        """, (fact_airvisual["aqi"], fact_airvisual["main_pollutant"],
              fact_airvisual["temp"], fact_airvisual["humidity"],
              fact_airvisual["pressure"], fact_airvisual["timestamp"]))

        db_conn.commit()
        context.log.info("Successfully loaded data into PostgreSQL tables.")
    except Exception as e:
        db_conn.rollback()
        context.log.error(f"Database load failed: {e}")
        raise
    finally:
        cur.close()

# --- Job Definition ---
@job(
    resource_defs={"postgres": postgres_resource}
)
def airvisual_pipeline_lat_long_v1():
    validated = read_data_airvisual(get_airvisual_data_hourly())
    load_data_airvisual_to_postgresql(validated)

if __name__ == "__main__":
    airvisual_pipeline_lat_long_v1.execute_in_process()