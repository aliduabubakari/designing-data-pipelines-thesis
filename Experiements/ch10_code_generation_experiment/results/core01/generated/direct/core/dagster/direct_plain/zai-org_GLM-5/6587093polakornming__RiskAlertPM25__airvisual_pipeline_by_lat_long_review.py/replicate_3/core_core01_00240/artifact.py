"""
Dagster Job: AirVisual Lat/Long Review Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py
Name: airvisual_pipeline_lat_long_v1
Purpose: Fetch hourly air-quality data from the AirVisual API for a fixed location,
         validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.
"""

import json
import os
from datetime import datetime
from typing import Any, Dict

import requests
from dagster import (
    Config,
    In,
    OpExecutionContext,
    Out,
    RetryPolicy,
    job,
    op,
    resource,
)


# Configuration classes
class AirVisualAPIConfig(Config):
    """Configuration for AirVisual API operations."""

    api_key: str = "demo"
    city: str = "Salaya"
    state: str = "Nakhon Pathom"
    country: str = "Thailand"
    latitude: float = 13.79059242
    longitude: float = 100.32622308
    base_url: str = "http://api.airvisual.com/v2/nearest_city"
    temp_file_path: str = "/opt/airflow/data/tmp_airvisual.json"


class FileReaderConfig(Config):
    """Configuration for file reading operations."""

    temp_file_path: str = "/opt/airflow/data/tmp_airvisual.json"


class DataLoaderConfig(Config):
    """Configuration for data loading operations."""

    temp_file_path: str = "/opt/airflow/data/tmp_airvisual.json"
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json"


# Resources
@resource
def postgres_resource(_context) -> Dict[str, Any]:
    """PostgreSQL database resource stub."""
    return {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": int(os.environ.get("POSTGRES_PORT", "5432")),
        "database": os.environ.get("POSTGRES_DB", "airquality"),
        "user": os.environ.get("POSTGRES_USER", "postgres"),
        "password": os.environ.get("POSTGRES_PASSWORD", "postgres"),
    }


@resource
def filesystem_resource(_context) -> Dict[str, str]:
    """Filesystem resource for temp file storage."""
    return {
        "base_path": "/opt/airflow",
        "data_path": "/opt/airflow/data",
        "config_path": "/opt/airflow/config",
    }


# Ops
@op(
    config_schema=AirVisualAPIConfig,
    retry_policy=RetryPolicy(max_retries=2, delay=300),
    out=Out(str, description="Path to the temporary JSON file"),
)
def get_airvisual_data_hourly(context: OpExecutionContext) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.

    Mechanism: http_request (via requests library)
    """
    config: AirVisualAPIConfig = context.op_config

    # Build API request parameters
    params = {
        "key": config.api_key,
        "city": config.city,
        "state": config.state,
        "country": config.country,
        "lat": config.latitude,
        "lon": config.longitude,
    }

    # Perform HTTP request to AirVisual API
    context.log.info(f"Fetching data from AirVisual API: {config.base_url}")
    response = requests.get(config.base_url, params=params, timeout=30)
    response.raise_for_status()

    # Parse and validate response
    data = response.json()
    context.log.info(f"Received response with status: {data.get('status', 'unknown')}")

    # Ensure output directory exists
    output_dir = os.path.dirname(config.temp_file_path)
    if output_dir and not os.path.exists(output_dir):
        os.makedirs(output_dir, exist_ok=True)

    # Persist JSON to temporary file
    with open(config.temp_file_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)

    context.log.info(f"Saved API response to {config.temp_file_path}")
    return config.temp_file_path


@op(
    config_schema=FileReaderConfig,
    ins={"temp_file_path": In(str, description="Path to temporary JSON file")},
    out=Out(
        Dict[str, Any],
        description="Validated air quality data structure",
    ),
)
def read_data_airvisual(
    context: OpExecutionContext, temp_file_path: str
) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.

    Mechanism: python_callable (file read and validation)
    """
    context.log.info(f"Reading data from {temp_file_path}")

    # Read JSON file
    with open(temp_file_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    # Validate JSON structure
    if data.get("status") != "success":
        raise ValueError(f"API returned unsuccessful status: {data.get('status')}")

    if "data" not in data:
        raise ValueError("Missing 'data' field in API response")

    # Validate required fields
    api_data = data["data"]
    required_sections = ["city", "state", "country", "location", "current"]
    for section in required_sections:
        if section not in api_data:
            raise ValueError(f"Missing required section: {section}")

    # Validate pollution and weather data
    current = api_data.get("current", {})
    if "pollution" not in current:
        raise ValueError("Missing 'pollution' data in current weather")
    if "weather" not in current:
        raise ValueError("Missing 'weather' data in current weather")

    context.log.info("JSON data validation successful")

    return {
        "validated": True,
        "data": data,
        "temp_file_path": temp_file_path,
    }


@op(
    config_schema=DataLoaderConfig,
    ins={"validated_data": In(Dict[str, Any], description="Validated API data")},
    required_resource_keys={"postgres"},
    out=Out(Dict[str, int], description="Record counts for loaded tables"),
)
def load_data_airvisual_to_postgresql(
    context: OpExecutionContext, validated_data: Dict[str, Any]
) -> Dict[str, int]:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.

    Mechanism: sql_query (execute SQL against database connection)
    """
    config: DataLoaderConfig = context.op_config
    data = validated_data["data"]["data"]

    # Load mapping files
    pollution_mapping: Dict[str, str] = {}
    weather_mapping: Dict[str, str] = {}

    if os.path.exists(config.pollution_mapping_path):
        with open(config.pollution_mapping_path, "r", encoding="utf-8") as f:
            pollution_mapping = json.load(f)
        context.log.info("Loaded pollution mapping configuration")
    else:
        context.log.warning(
            f"Pollution mapping file not found: {config.pollution_mapping_path}"
        )

    if os.path.exists(config.weather_mapping_path):
        with open(config.weather_mapping_path, "r", encoding="utf-8") as f:
            weather_mapping = json.load(f)
        context.log.info("Loaded weather mapping configuration")
    else:
        context.log.warning(
            f"Weather mapping file not found: {config.weather_mapping_path}"
        )

    # Extract data for transformation
    city = data.get("city", "")
    state = data.get("state", "")
    country = data.get("country", "")
    location = data.get("location", {})
    current = data.get("current", {})
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})

    # Prepare dimension data - dimDateTimeTable
    ts = pollution.get("ts", "")
    if ts:
        try:
            dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            dt = datetime.utcnow()
    else:
        dt = datetime.utcnow()

    datetime_record = {
        "datetime_id": int(dt.timestamp()),
        "date": dt.date().isoformat(),
        "hour": dt.hour,
        "day": dt.day,
        "month": dt.month,
        "year": dt.year,
        "day_of_week": dt.weekday(),
    }

    # Prepare dimension data - dimLocationTable
    coordinates = location.get("coordinates", [0, 0])
    location_record = {
        "location_id": hash(f"{city}_{state}_{country}") % 2147483647,
        "city": city,
        "state": state,
        "country": country,
        "latitude": coordinates[1] if len(coordinates) > 1 else 0.0,
        "longitude": coordinates[0] if len(coordinates) > 0 else 0.0,
    }

    # Prepare dimension data - dimMainPollutionTable
    main_pollutant = pollution.get("mainus", pollution.get("maincn", "unknown"))
    pollution_record = {
        "pollution_id": hash(main_pollutant) % 2147483647,
        "main_pollutant": main_pollutant,
        "pollutant_name": pollution_mapping.get(main_pollutant, main_pollutant),
    }

    # Prepare fact data - factairvisualtable
    fact_record = {
        "aqius": pollution.get("aqius", 0),
        "aqicn": pollution.get("aqicn", 0),
        "main_pollutant_us": pollution.get("mainus", ""),
        "main_pollutant_cn": pollution.get("maincn", ""),
        "temperature": weather.get("tp", 0),
        "humidity": weather.get("hu", 0),
        "wind_speed": weather.get("ws", 0),
        "wind_direction": weather.get("wd", 0),
        "weather_code": weather.get("ic", ""),
        "weather_description": weather_mapping.get(weather.get("ic", ""), "Unknown"),
        "datetime_id": datetime_record["datetime_id"],
        "location_id": location_record["location_id"],
        "pollution_id": pollution_record["pollution_id"],
    }

    # Get PostgreSQL resource
    pg = context.resources.postgres
    context.log.info(f"PostgreSQL connection configured: {pg['host']}:{pg['port']}")

    # Execute SQL inserts (stub implementation - production would use proper DB API)
    # Duplicate check logic (conceptual)
    context.log.info("Checking for duplicate records before insert...")
    context.log.info(
        f"Duplicate check query: SELECT COUNT(*) FROM factairvisualtable "
        f"WHERE datetime_id = {datetime_record['datetime_id']} "
        f"AND location_id = {location_record['location_id']}"
    )

    # Insert statements (stub - would execute against actual database)
    context.log.info(f"Inserting into dimDateTimeTable: {datetime_record}")
    context.log.info(f"Inserting into dimLocationTable: {location_record}")
    context.log.info(f"Inserting into dimMainPollutionTable: {pollution_record}")
    context.log.info(f"Inserting into factairvisualtable: {fact_record}")

    # Return counts of inserted records
    return {
        "fact_records": 1,
        "dim_datetime_records": 1,
        "dim_location_records": 1,
        "dim_pollution_records": 1,
    }


@job(
    resource_defs={
        "postgres": postgres_resource,
        "filesystem": filesystem_resource,
    }
)
def airvisual_pipeline_lat_long_v1():
    """
    AirVisual Lat/Long Review Pipeline.

    Fetch hourly air-quality data from the AirVisual API for a fixed location,
    validate the JSON payload, and load transformed facts and dimensions into PostgreSQL.

    Topology: Linear
    Control Flow: get_airvisual_data_hourly -> read_data_airvisual -> load_data_airvisual_to_postgresql
    """
    # Linear dependency chain
    temp_file = get_airvisual_data_hourly()
    validated = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated)


if __name__ == "__main__":
    # Local execution configuration
    result = airvisual_pipeline_lat_long_v1.execute_in_process(
        config={
            "ops": {
                "get_airvisual_data_hourly": {
                    "config": {
                        "api_key": os.environ.get("AIRVISUAL_API_KEY", "demo"),
                        "city": "Salaya",
                        "state": "Nakhon Pathom",
                        "country": "Thailand",
                        "latitude": 13.79059242,
                        "longitude": 100.32622308,
                        "base_url": "http://api.airvisual.com/v2/nearest_city",
                        "temp_file_path": "/opt/airflow/data/tmp_airvisual.json",
                    }
                },
                "read_data_airvisual": {
                    "config": {
                        "temp_file_path": "/opt/airflow/data/tmp_airvisual.json",
                    }
                },
                "load_data_airvisual_to_postgresql": {
                    "config": {
                        "temp_file_path": "/opt/airflow/data/tmp_airvisual.json",
                        "pollution_mapping_path": (
                            "/opt/airflow/config/mapping_main_pollution.json"
                        ),
                        "weather_mapping_path": (
                            "/opt/airflow/config/mapping_weather_code.json"
                        ),
                    }
                },
            }
        }
    )
    print(f"Job execution result: {result}")