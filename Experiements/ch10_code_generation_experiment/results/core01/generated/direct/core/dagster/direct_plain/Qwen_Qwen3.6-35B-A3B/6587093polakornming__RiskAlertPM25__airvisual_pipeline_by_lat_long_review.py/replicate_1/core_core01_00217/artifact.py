import os
import json
import logging
import requests
import psycopg2
from dagster import op, job, RetryPolicy

logger = logging.getLogger(__name__)

@op(
    config_schema={
        "api_key": str,
        "city": str,
        "state": str,
        "country": str,
        "lat": float,
        "lon": float,
        "output_path": str,
    },
    retries=RetryPolicy(max_retries=2, delay=300),
)
def get_airvisual_data_hourly(context) -> str:
    """
    Mechanism: http_request
    Fetches hourly air-quality data from the AirVisual API and persists it as a temporary JSON file.
    """
    cfg = context.op_config
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "city": cfg["city"],
        "state": cfg["state"],
        "country": cfg["country"],
        "lat": cfg["lat"],
        "lon": cfg["lon"],
        "key": cfg["api_key"],
    }
    logger.info(f"Fetching AirVisual data for {cfg['city']}, {cfg['country']}")
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    os.makedirs(os.path.dirname(cfg["output_path"]), exist_ok=True)
    with open(cfg["output_path"], "w") as f:
        json.dump(data, f, indent=2)
    logger.info(f"Saved AirVisual data to {cfg['output_path']}")
    return cfg["output_path"]

@op(
    config_schema={"input_path": str},
)
def read_data_airvisual(context, json_path: str) -> dict:
    """
    Mechanism: file_read / validation
    Reads and validates the downloaded JSON data structure.
    """
    cfg = context.op_config
    logger.info(f"Reading and validating AirVisual data from {cfg['input_path']}")
    with open(cfg["input_path"], "r") as f:
        data = json.load(f)

    if not isinstance(data, dict):
        raise ValueError("Invalid JSON structure: expected a dictionary.")
    if "data" not in data:
        raise ValueError("Invalid JSON structure: missing 'data' key.")
    logger.info("AirVisual data validated successfully.")
    return data

@op(
    config_schema={
        "db_host": str,
        "db_port": int,
        "db_user": str,
        "db_password": str,
        "db_name": str,
        "pollution_mapping_path": str,
        "weather_mapping_path": str,
    },
)
def load_data_airvisual_to_postgresql(context, validated_data: dict) -> None:
    """
    Mechanism: sql_query
    Transforms validated air-quality data and loads fact and dimension tables into PostgreSQL.
    Includes duplicate-check logic via ON CONFLICT DO NOTHING.
    """
    cfg = context.op_config
    logger.info("Loading transformed data into PostgreSQL...")

    # Load mappings
    with open(cfg["pollution_mapping_path"], "r") as f:
        pollution_map = json.load(f)
    with open(cfg["weather_mapping_path"], "r") as f:
        weather_map = json.load(f)

    # Extract data
    air_data = validated_data.get("data", {})
    current = air_data.get("current", {})
    city_info = air_data.get("city", "")
    state_info = air_data.get("state", "")
    country_info = air_data.get("country", "")
    location = air_data.get("location", {})
    lat = location.get("latitude", 0)
    lon = location.get("longitude", 0)

    # Transform dimensions
    dim_location = {
        "city": city_info,
        "state": state_info,
        "country": country_info,
        "latitude": lat,
        "longitude": lon,
    }
    dim_datetime = {
        "datetime": current.get("time", ""),
        "timezone": current.get("timezone", ""),
    }
    main_pollution = {
        "aqi": current.get("aqi", 0),
        "main_pollutant": current.get("tp", "unknown"),
        "pollution_code": pollution_map.get(current.get("tp", ""), "unknown"),
        "weather_code": weather_map.get(current.get("weather_code", ""), "unknown"),
    }

    # Connect to DB
    conn = psycopg2.connect(
        host=cfg["db_host"],
        port=cfg["db_port"],
        user=cfg["db_user"],
        password=cfg["db_password"],
        dbname=cfg["db_name"],
    )
    cur = conn.cursor()

    try:
        # Load dimLocationTable
        cur.execute(
            """
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (city, state, country) DO NOTHING;
            """,
            (dim_location["city"], dim_location["state"], dim_location["country"],
             dim_location["latitude"], dim_location["longitude"]),
        )

        # Load dimDateTimeTable
        cur.execute(
            """
            INSERT INTO dimDateTimeTable (datetime, timezone)
            VALUES (%s, %s)
            ON CONFLICT (datetime) DO NOTHING;
            """,
            (dim_datetime["datetime"], dim_datetime["timezone"]),
        )

        # Load dimMainPollutionTable
        cur.execute(
            """
            INSERT INTO dimMainPollutionTable (aqi, main_pollutant, pollution_code, weather_code)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (main_pollutant, pollution_code) DO NOTHING;
            """,
            (main_pollution["aqi"], main_pollution["main_pollutant"],
             main_pollution["pollution_code"], main_pollution["weather_code"]),
        )

        # Load factairvisualtable
        cur.execute(
            """
            INSERT INTO factairvisualtable (location_id, datetime_id, aqi, main_pollutant, pollution_code, weather_code)
            VALUES (
                (SELECT id FROM dimLocationTable WHERE city=%s AND state=%s AND country=%s),
                (SELECT id FROM dimDateTimeTable WHERE datetime=%s),
                %s, %s, %s, %s
            )
            ON CONFLICT (location_id, datetime_id) DO NOTHING;
            """,
            (dim_location["city"], dim_location["state"], dim_location["country"],
             dim_datetime["datetime"],
             main_pollution["aqi"], main_pollution["main_pollutant"],
             main_pollution["pollution_code"], main_pollution["weather_code"]),
        )

        conn.commit()
        logger.info("Successfully loaded data into PostgreSQL.")
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cur.close()
        conn.close()

@job(
    name="airvisual_pipeline_lat_long_v1",
)
def airvisual_pipeline_lat_long_v1():
    json_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(json_path)
    load_data_airvisual_to_postgresql(validated_data)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    airvisual_pipeline_lat_long_v1.execute_in_process()