"""
AirVisual Lat/Long Review Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py
Purpose: Fetch hourly air-quality data from the AirVisual API for a fixed location,
         validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.
"""

from prefect import flow, task
import requests
import json
import os
from datetime import datetime
from typing import Dict, Any, Optional, Tuple


# Configuration constants
API_URL = "http://api.airvisual.com/v2/nearest_city"
CONFIG_PATH = "config/config.conf"
TEMP_JSON_PATH = "/opt/airflow/data/tmp_airvisual.json"
MAPPING_POLLUTION_PATH = "/opt/airflow/config/mapping_main_pollution.json"
MAPPING_WEATHER_CODE_PATH = "/opt/airflow/config/mapping_weather_code.json"

# Default location parameters
DEFAULT_CITY = "Salaya"
DEFAULT_STATE = "Nakhon Pathom"
DEFAULT_COUNTRY = "Thailand"
DEFAULT_LATITUDE = "13.79059242"
DEFAULT_LONGITUDE = "100.32622308"


def load_config(config_path: str) -> Dict[str, str]:
    """Load configuration from config file."""
    config = {}
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    config[key.strip()] = value.strip()
    return config


@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly(
    api_key: str,
    latitude: str = DEFAULT_LATITUDE,
    longitude: str = DEFAULT_LONGITUDE,
    output_path: str = TEMP_JSON_PATH
) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API
    and persist it as a temporary JSON file.

    Mechanism: http_request
    """
    # Ensure output directory exists
    output_dir = os.path.dirname(output_path)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    # Build API request parameters using lat/long
    params = {
        "lat": latitude,
        "lon": longitude,
        "key": api_key
    }

    # Perform HTTP request to AirVisual API
    response = requests.get(API_URL, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()

    # Write to temporary JSON file
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)

    return output_path


@task
def read_data_airvisual(input_path: str = TEMP_JSON_PATH) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.

    Mechanism: file read with validation
    """
    with open(input_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    # Validate API response status
    if data.get("status") != "success":
        raise ValueError(f"API returned non-success status: {data.get('status')}")

    # Validate required data structure
    if "data" not in data:
        raise ValueError("Missing 'data' field in API response")

    api_data = data["data"]

    # Validate expected structure fields
    required_fields = ["location", "current"]
    for field in required_fields:
        if field not in api_data:
            raise ValueError(f"Missing required field in response data: {field}")

    # Validate nested structures
    if "pollution" not in api_data.get("current", {}):
        raise ValueError("Missing 'pollution' data in current measurements")

    if "weather" not in api_data.get("current", {}):
        raise ValueError("Missing 'weather' data in current measurements")

    return data


@task
def load_data_airvisual_to_postgresql(
    validated_data: Dict[str, Any],
    pollution_mapping_path: str = MAPPING_POLLUTION_PATH,
    weather_code_mapping_path: str = MAPPING_WEATHER_CODE_PATH,
    db_connection_string: Optional[str] = None
) -> Dict[str, int]:
    """
    Transform validated air-quality data and load fact and dimension
    tables into PostgreSQL.

    Mechanism: sql_query (database operations)
    """
    # Import psycopg2 for PostgreSQL operations
    try:
        import psycopg2
        from psycopg2.extras import execute_values
    except ImportError:
        raise ImportError("psycopg2 is required for PostgreSQL operations")

    # Load mapping configurations
    pollution_mapping = {}
    if os.path.exists(pollution_mapping_path):
        with open(pollution_mapping_path, "r", encoding="utf-8") as f:
            pollution_mapping = json.load(f)

    weather_code_mapping = {}
    if os.path.exists(weather_code_mapping_path):
        with open(weather_code_mapping_path, "r", encoding="utf-8") as f:
            weather_code_mapping = json.load(f)

    # Extract data from validated response
    api_data = validated_data["data"]
    location = api_data.get("location", {})
    current = api_data.get("current", {})
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})

    # Get coordinates
    coordinates = location.get("coordinates", [None, None])
    longitude_val = coordinates[0] if len(coordinates) > 0 else None
    latitude_val = coordinates[1] if len(coordinates) > 1 else None

    # Parse timestamp
    ts_str = current.get("ts", "")
    if ts_str:
        dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    else:
        dt = datetime.utcnow()

    # Connect to PostgreSQL
    conn_string = db_connection_string or os.environ.get(
        "POSTGRES_CONN_STRING",
        "postgresql://postgres:postgres@localhost:5432/airquality"
    )
    conn = psycopg2.connect(conn_string)
    cursor = conn.cursor()

    records_loaded = {
        "factairvisualtable": 0,
        "dimDateTimeTable": 0,
        "dimLocationTable": 0,
        "dimMainPollutionTable": 0
    }

    try:
        # Insert into dimLocationTable (with duplicate check)
        cursor.execute("""
            SELECT location_id FROM dimLocationTable
            WHERE longitude = %s AND latitude = %s
        """, (longitude_val, latitude_val))
        result = cursor.fetchone()

        if result:
            location_id = result[0]
        else:
            cursor.execute("""
                INSERT INTO dimLocationTable (location_type, longitude, latitude, city, state, country)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING location_id
            """, (
                location.get("type"),
                longitude_val,
                latitude_val,
                DEFAULT_CITY,
                DEFAULT_STATE,
                DEFAULT_COUNTRY
            ))
            location_id = cursor.fetchone()[0]
            records_loaded["dimLocationTable"] = 1

        # Insert into dimDateTimeTable (with duplicate check)
        cursor.execute("""
            SELECT datetime_id FROM dimDateTimeTable WHERE timestamp = %s
        """, (dt,))
        result = cursor.fetchone()

        if result:
            datetime_id = result[0]
        else:
            cursor.execute("""
                INSERT INTO dimDateTimeTable (timestamp, year, month, day, hour)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING datetime_id
            """, (dt, dt.year, dt.month, dt.day, dt.hour))
            datetime_id = cursor.fetchone()[0]
            records_loaded["dimDateTimeTable"] = 1

        # Insert into dimMainPollutionTable (with duplicate check)
        main_pollutant = pollution.get("mainus")
        aqius_value = pollution.get("aqius", 0)

        cursor.execute("""
            SELECT pollution_id FROM dimMainPollutionTable WHERE main_pollutant = %s
        """, (main_pollutant,))
        result = cursor.fetchone()

        if result:
            pollution_id = result[0]
        else:
            pollutant_mapping_data = pollution_mapping.get(main_pollutant, {})
            cursor.execute("""
                INSERT INTO dimMainPollutionTable (main_pollutant, aqius_value, pollution_mapping)
                VALUES (%s, %s, %s)
                RETURNING pollution_id
            """, (main_pollutant, aqius_value, json.dumps(pollutant_mapping_data)))
            pollution_id = cursor.fetchone()[0]
            records_loaded["dimMainPollutionTable"] = 1

        # Insert into factairvisualtable (with duplicate check)
        cursor.execute("""
            SELECT 1 FROM factairvisualtable
            WHERE location_id = %s AND datetime_id = %s
        """, (location_id, datetime_id))
        result = cursor.fetchone()

        if not result:
            # Map weather code if available
            weather_icon = weather.get("ic", "")
            weather_description = weather_code_mapping.get(weather_icon, {}).get("description", "")

            cursor.execute("""
                INSERT INTO factairvisualtable (
                    location_id, datetime_id, pollution_id,
                    aqius, aqicn, tp, pr, hu, ws, wd, ic, weather_description
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                location_id,
                datetime_id,
                pollution_id,
                pollution.get("aqius"),
                pollution.get("aqicn"),
                weather.get("tp"),
                weather.get("pr"),
                weather.get("hu"),
                weather.get("ws"),
                weather.get("wd"),
                weather_icon,
                weather_description
            ))
            records_loaded["factairvisualtable"] = cursor.rowcount

        conn.commit()

    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cursor.close()
        conn.close()

    return records_loaded


@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1(
    api_key: Optional[str] = None,
    db_connection_string: Optional[str] = None,
    latitude: str = DEFAULT_LATITUDE,
    longitude: str = DEFAULT_LONGITUDE
) -> Dict[str, int]:
    """
    AirVisual Lat/Long Review Pipeline

    Fetch hourly air-quality data from AirVisual API for a fixed location,
    validate the JSON payload, and load transformed facts and dimensions
    into PostgreSQL.

    Topology: Linear (sequential execution)
    Business Domain: environmental_monitoring

    For deployment scheduling, use:
        prefect deployment build airvisual_pipeline_lat_long_v1:airvisual_pipeline_lat_long_v1 \\
            --cron "0 * * * *" --name "hourly-airvisual" \\
            --param api_key="YOUR_API_KEY"
    """
    # Load configuration file if exists
    config = load_config(CONFIG_PATH)

    # Get API key from parameter, config, or environment
    if api_key is None:
        api_key = config.get("api_key", os.environ.get("AIRVISUAL_API_KEY", ""))

    if not api_key:
        raise ValueError("API key is required. Set AIRVISUAL_API_KEY environment variable or pass api_key parameter.")

    # Step 1: Fetch data from AirVisual API
    json_path = get_airvisual_data_hourly(
        api_key=api_key,
        latitude=latitude,
        longitude=longitude
    )

    # Step 2: Read and validate JSON data
    validated_data = read_data_airvisual(input_path=json_path)

    # Step 3: Load to PostgreSQL
    records = load_data_airvisual_to_postgresql(
        validated_data=validated_data,
        db_connection_string=db_connection_string
    )

    return records


if __name__ == "__main__":
    airvisual_pipeline_lat_long_v1()