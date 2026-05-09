"""
AirVisual Lat/Long Review Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py
Purpose: Fetch hourly air-quality data from the AirVisual API for a fixed location,
validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.
"""

import json
import os
from datetime import datetime
from typing import Any, Dict, Optional

import requests
from prefect import flow, get_run_logger, task
from prefect.tasks import exponential_backoff

# Configuration constants
CONFIG_FILE = "config/config.conf"
TEMP_JSON_PATH = "/opt/airflow/data/tmp_airvisual.json"
MAPPING_POLLUTION_PATH = "/opt/airflow/config/mapping_main_pollution.json"
MAPPING_WEATHER_CODE_PATH = "/opt/airflow/config/mapping_weather_code.json"

# API parameters
CITY = "Salaya"
STATE = "Nakhon Pathom"
COUNTRY = "Thailand"
LATITUDE = "13.79059242"
LONGITUDE = "100.32622308"

# AirVisual API endpoint
AIRVISUAL_API_URL = "http://api.airvisual.com/v2/nearest_city"


def load_config(config_path: str) -> Dict[str, Any]:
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


@task(
    name="get_airvisual_data_hourly",
    retries=2,
    retry_delay_seconds=300,
    retry_backoff_fn=exponential_backoff(backoff_factor=2),
)
def get_airvisual_data_hourly(
    api_key: str,
    city: str = CITY,
    state: str = STATE,
    country: str = COUNTRY,
    latitude: str = LATITUDE,
    longitude: str = LONGITUDE,
    output_path: str = TEMP_JSON_PATH,
) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist as temporary JSON file.

    Mechanism: http_request (requests library)

    Args:
        api_key: AirVisual API key
        city: City name
        state: State/province name
        country: Country name
        latitude: Location latitude
        longitude: Location longitude
        output_path: Path to save the JSON response

    Returns:
        Path to the saved JSON file
    """
    logger = get_run_logger()
    logger.info(f"Fetching AirVisual data for {city}, {state}, {country}")

    params = {
        "key": api_key,
        "lat": latitude,
        "lon": longitude,
    }

    response = requests.get(AIRVISUAL_API_URL, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()

    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)

    logger.info(f"Data saved to {output_path}")
    return output_path


@task(name="read_data_airvisual")
def read_data_airvisual(input_path: str = TEMP_JSON_PATH) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.

    Args:
        input_path: Path to the JSON file

    Returns:
        Validated air quality data dictionary
    """
    logger = get_run_logger()
    logger.info(f"Reading data from {input_path}")

    with open(input_path, "r") as f:
        data = json.load(f)

    required_fields = ["status", "data"]
    for field in required_fields:
        if field not in data:
            raise ValueError(f"Missing required field: {field}")

    if data.get("status") != "success":
        raise ValueError(f"API returned non-success status: {data.get('status')}")

    api_data = data.get("data", {})
    if "current" not in api_data:
        raise ValueError("Missing 'current' field in API response")

    if "pollution" not in api_data.get("current", {}):
        raise ValueError("Missing 'pollution' field in current data")

    if "location" not in api_data:
        raise ValueError("Missing 'location' field in API response")

    logger.info("Data validation successful")
    return data


@task(name="load_data_airvisual_to_postgresql")
def load_data_airvisual_to_postgresql(
    validated_data: Dict[str, Any],
    pollution_mapping_path: str = MAPPING_POLLUTION_PATH,
    weather_code_mapping_path: str = MAPPING_WEATHER_CODE_PATH,
    db_connection_string: Optional[str] = None,
) -> Dict[str, int]:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.

    Mechanism: sql_query (psycopg2 for database operations)

    Args:
        validated_data: Validated API response data
        pollution_mapping_path: Path to pollution mapping config
        weather_code_mapping_path: Path to weather code mapping config
        db_connection_string: PostgreSQL connection string

    Returns:
        Dictionary with row counts for each table
    """
    logger = get_run_logger()
    logger.info("Starting data transformation and load to PostgreSQL")

    pollution_mapping = {}
    if os.path.exists(pollution_mapping_path):
        with open(pollution_mapping_path, "r") as f:
            pollution_mapping = json.load(f)

    weather_code_mapping = {}
    if os.path.exists(weather_code_mapping_path):
        with open(weather_code_mapping_path, "r") as f:
            weather_code_mapping = json.load(f)

    api_data = validated_data.get("data", {})
    current = api_data.get("current", {})
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})
    location = api_data.get("location", {})

    timestamp = pollution.get("ts")
    if timestamp:
        dt = datetime.fromtimestamp(timestamp)
        dim_datetime = {
            "datetime_id": timestamp,
            "full_date": dt.strftime("%Y-%m-%d"),
            "hour": dt.hour,
            "day": dt.day,
            "month": dt.month,
            "year": dt.year,
            "day_of_week": dt.weekday(),
        }
    else:
        now = datetime.now()
        dim_datetime = {
            "datetime_id": int(now.timestamp()),
            "full_date": now.strftime("%Y-%m-%d"),
            "hour": now.hour,
            "day": now.day,
            "month": now.month,
            "year": now.year,
            "day_of_week": now.weekday(),
        }

    coordinates = location.get("coordinates", [float(LATITUDE), float(LONGITUDE)])
    dim_location = {
        "location_id": f"{coordinates[0]}_{coordinates[1]}",
        "city": location.get("city", CITY),
        "state": location.get("state", STATE),
        "country": location.get("country", COUNTRY),
        "latitude": coordinates[0],
        "longitude": coordinates[1],
    }

    main_pollutant = pollution.get("mainus", "unknown")
    dim_pollution = {
        "pollution_id": main_pollutant,
        "pollution_name": pollution_mapping.get(main_pollutant, main_pollutant),
        "description": f"Main pollutant: {main_pollutant}",
    }

    fact_record = {
        "datetime_id": dim_datetime["datetime_id"],
        "location_id": dim_location["location_id"],
        "pollution_id": dim_pollution["pollution_id"],
        "aqi": pollution.get("aqius"),
        "pm25": pollution.get("pm25"),
        "pm10": pollution.get("pm10"),
        "temperature": weather.get("tp"),
        "humidity": weather.get("hu"),
        "pressure": weather.get("pr"),
        "wind_speed": weather.get("ws"),
        "wind_direction": weather.get("wd"),
        "weather_code": weather.get("ic"),
        "weather_description": weather_code_mapping.get(weather.get("ic", ""), "Unknown"),
    }

    row_counts = {
        "factairvisualtable": 0,
        "dimDateTimeTable": 0,
        "dimLocationTable": 0,
        "dimMainPollutionTable": 0,
    }

    try:
        import psycopg2

        conn_string = db_connection_string or os.environ.get(
            "POSTGRES_CONN_STRING", ""
        )

        if not conn_string:
            logger.warning(
                "No database connection string provided. Skipping database load."
            )
            logger.info(f"Would insert fact record: {fact_record}")
            logger.info(f"Would insert dim_datetime: {dim_datetime}")
            logger.info(f"Would insert dim_location: {dim_location}")
            logger.info(f"Would insert dim_pollution: {dim_pollution}")
            return row_counts

        conn = psycopg2.connect(conn_string)
        cur = conn.cursor()

        cur.execute(
            """
            INSERT INTO "dimDateTimeTable"
            (datetime_id, full_date, hour, day, month, year, day_of_week)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime_id) DO NOTHING
            """,
            (
                dim_datetime["datetime_id"],
                dim_datetime["full_date"],
                dim_datetime["hour"],
                dim_datetime["day"],
                dim_datetime["month"],
                dim_datetime["year"],
                dim_datetime["day_of_week"],
            ),
        )
        row_counts["dimDateTimeTable"] = cur.rowcount

        cur.execute(
            """
            INSERT INTO "dimLocationTable"
            (location_id, city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_id) DO NOTHING
            """,
            (
                dim_location["location_id"],
                dim_location["city"],
                dim_location["state"],
                dim_location["country"],
                dim_location["latitude"],
                dim_location["longitude"],
            ),
        )
        row_counts["dimLocationTable"] = cur.rowcount

        cur.execute(
            """
            INSERT INTO "dimMainPollutionTable"
            (pollution_id, pollution_name, description)
            VALUES (%s, %s, %s)
            ON CONFLICT (pollution_id) DO NOTHING
            """,
            (
                dim_pollution["pollution_id"],
                dim_pollution["pollution_name"],
                dim_pollution["description"],
            ),
        )
        row_counts["dimMainPollutionTable"] = cur.rowcount

        cur.execute(
            """
            INSERT INTO "factairvisualtable" (
                datetime_id, location_id, pollution_id, aqi, pm25, pm10,
                temperature, humidity, pressure, wind_speed, wind_direction,
                weather_code, weather_description
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime_id, location_id) DO NOTHING
            """,
            (
                fact_record["datetime_id"],
                fact_record["location_id"],
                fact_record["pollution_id"],
                fact_record["aqi"],
                fact_record["pm25"],
                fact_record["pm10"],
                fact_record["temperature"],
                fact_record["humidity"],
                fact_record["pressure"],
                fact_record["wind_speed"],
                fact_record["wind_direction"],
                fact_record["weather_code"],
                fact_record["weather_description"],
            ),
        )
        row_counts["factairvisualtable"] = cur.rowcount

        conn.commit()
        cur.close()
        conn.close()

        logger.info(
            f"Successfully loaded data to PostgreSQL. Row counts: {row_counts}"
        )

    except ImportError:
        logger.warning("psycopg2 not installed. Skipping database operations.")
        logger.info(f"Prepared fact record: {fact_record}")
    except Exception as e:
        logger.error(f"Database operation failed: {e}")
        raise

    return row_counts


@flow(
    name="airvisual_pipeline_lat_long_v1",
    description="Fetch hourly air-quality data from AirVisual API, validate, and load to PostgreSQL",
)
def airvisual_pipeline_lat_long_v1(
    api_key: Optional[str] = None,
    db_connection_string: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Main flow for AirVisual Lat/Long Review Pipeline.

    Fetches hourly air-quality data from the AirVisual API for a fixed location,
    validates the JSON payload, and loads transformed facts and dimensions into PostgreSQL.

    Args:
        api_key: AirVisual API key (if not provided, loaded from config)
        db_connection_string: PostgreSQL connection string

    Returns:
        Dictionary with pipeline results
    """
    logger = get_run_logger()
    logger.info("Starting AirVisual Lat/Long Review Pipeline")

    config = load_config(CONFIG_FILE)

    if not api_key:
        api_key = config.get("api_key") or os.environ.get("AIRVISUAL_API_KEY", "")

    if not api_key:
        raise ValueError(
            "API key must be provided via parameter, config file, "
            "or AIRVISUAL_API_KEY environment variable"
        )

    json_path = get_airvisual_data_hourly(api_key=api_key)

    validated_data = read_data_airvisual(input_path=json_path)

    row_counts = load_data_airvisual_to_postgresql(
        validated_data=validated_data,
        db_connection_string=db_connection_string,
    )

    result = {
        "status": "success",
        "json_path": json_path,
        "row_counts": row_counts,
    }

    logger.info(f"Pipeline completed successfully: {result}")
    return result


# Deployment scheduling note:
# To schedule this flow for hourly execution, create a deployment:
#   prefect deployment build airvisual_pipeline_lat_long_v1:airvisual_pipeline_lat_long_v1 \
#       --name "hourly-airvisual" \
#       --schedule "0 * * * *" \
#       --apply
# This runs the pipeline every hour at the top of the hour.

if __name__ == "__main__":
    airvisual_pipeline_lat_long_v1()