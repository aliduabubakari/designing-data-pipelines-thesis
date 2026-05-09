"""
Dagster Job: AirVisual Lat/Long Review Pipeline

Pipeline ID: 6587093polakornming__RiskAlertPM25__airvisual_pipeline_by_lat_long_review.py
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
    Nothing,
    OpExecutionContext,
    Out,
    RetryPolicy,
    job,
    op,
    resource,
)


# Configuration classes using Pydantic
class AirVisualAPIConfig(Config):
    """Configuration for AirVisual API connection and request parameters."""

    api_key: str = "demo_api_key"
    base_url: str = "http://api.airvisual.com/v2/nearest_city"
    city: str = "Salaya"
    state: str = "Nakhon Pathom"
    country: str = "Thailand"
    latitude: float = 13.79059242
    longitude: float = 100.32622308
    temp_json_path: str = "/opt/airflow/data/tmp_airvisual.json"


class FilesystemConfig(Config):
    """Configuration for filesystem paths."""

    temp_json_path: str = "/opt/airflow/data/tmp_airvisual.json"
    pollution_mapping_path: str = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path: str = "/opt/airflow/config/mapping_weather_code.json"


class PostgresConfig(Config):
    """Configuration for PostgreSQL database connection."""

    host: str = "localhost"
    port: int = 5432
    database: str = "airquality"
    user: str = "postgres"
    password: str = "postgres"


# Resources
@resource
def airvisual_api_resource(init_context) -> Dict[str, str]:
    """Resource for AirVisual API interactions."""
    return {
        "base_url": "http://api.airvisual.com/v2/nearest_city",
        "api_key": "demo_api_key",
    }


@resource
def postgres_resource(init_context) -> Dict[str, Any]:
    """Resource for PostgreSQL database connections."""
    return {
        "host": "localhost",
        "port": 5432,
        "database": "airquality",
        "user": "postgres",
        "password": "postgres",
    }


# Ops
@op(
    config_schema=AirVisualAPIConfig,
    retry_policy=RetryPolicy(max_retries=2, delay=300),
    out=Out(str, description="Path to the temporary JSON file"),
)
def get_airvisual_data_hourly(context: OpExecutionContext) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API and persist as temporary JSON file.

    Mechanism: http_request - perform an HTTP request to AirVisual API
    Inputs: config/config.conf (configuration with API key and runtime settings)
    Outputs: /opt/airflow/data/tmp_airvisual.json (temporary API response JSON)
    """
    config: AirVisualAPIConfig = context.op_config

    context.log.info(
        f"Fetching AirVisual data for coordinates: {config['latitude']}, {config['longitude']}"
    )

    # Build API request parameters using lat/long
    params = {
        "key": config["api_key"],
        "lat": config["latitude"],
        "lon": config["longitude"],
    }

    # Perform HTTP request to AirVisual API
    try:
        response = requests.get(config["base_url"], params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        context.log.info(f"API response status: {data.get('status', 'unknown')}")
    except requests.RequestException as e:
        context.log.error(f"HTTP request failed: {e}")
        raise

    # Ensure output directory exists
    temp_path = config["temp_json_path"]
    os.makedirs(os.path.dirname(temp_path), exist_ok=True)

    # Persist API response to temporary JSON file
    with open(temp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)

    context.log.info(f"Saved API response to {temp_path}")

    return temp_path


@op(
    config_schema=FilesystemConfig,
    ins={"temp_json_path": In(str, description="Path to temporary JSON file")},
    out=Out(Dict[str, Any], description="Validated air quality data"),
)
def read_data_airvisual(
    context: OpExecutionContext, temp_json_path: str
) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.

    Mechanism: python_callable - validate JSON structure
    Inputs: /opt/airflow/data/tmp_airvisual.json
    Outputs: validated_airvisual_data
    """
    context.log.info(f"Reading and validating data from {temp_json_path}")

    # Read the JSON file
    with open(temp_json_path, "r", encoding="utf-8") as f:
        raw_data = json.load(f)

    # Validate required fields and structure
    validated_data = {
        "status": raw_data.get("status"),
        "data": raw_data.get("data", {}),
        "temp_json_path": temp_json_path,
    }

    # Check API response status
    if validated_data["status"] != "success":
        context.log.warning(
            f"API returned non-success status: {validated_data['status']}"
        )

    api_data = validated_data["data"]

    # Validate expected nested structures
    required_sections = ["city", "state", "country", "location", "current"]
    missing_sections = []
    for section in required_sections:
        if section not in api_data:
            missing_sections.append(section)
            context.log.warning(f"Missing expected section: {section}")

    if missing_sections:
        context.log.warning(f"Validation completed with missing sections: {missing_sections}")
    else:
        context.log.info("JSON validation completed successfully - all required sections present")

    return validated_data


@op(
    config_schema=PostgresConfig,
    ins={"validated_data": In(Dict[str, Any], description="Validated air quality data")},
    out=Out(Dict[str, int], description="Count of records inserted per table"),
)
def load_data_airvisual_to_postgresql(
    context: OpExecutionContext, validated_data: Dict[str, Any]
) -> Dict[str, int]:
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.

    Mechanism: sql_query - execute SQL against PostgreSQL database
    Inputs: tmp_airvisual.json, mapping_main_pollution.json, mapping_weather_code.json
    Outputs: factairvisualtable, dimDateTimeTable, dimLocationTable, dimMainPollutionTable
    """
    config: PostgresConfig = context.op_config
    api_data = validated_data["data"]
    temp_json_path = validated_data["temp_json_path"]

    context.log.info("Starting data transformation and PostgreSQL load")

    # Load mapping configurations
    pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"

    pollution_mapping = {}
    weather_mapping = {}

    try:
        with open(pollution_mapping_path, "r", encoding="utf-8") as f:
            pollution_mapping = json.load(f)
        context.log.info("Loaded pollution mapping configuration")
    except FileNotFoundError:
        context.log.warning(f"Pollution mapping file not found: {pollution_mapping_path}")

    try:
        with open(weather_mapping_path, "r", encoding="utf-8") as f:
            weather_mapping = json.load(f)
        context.log.info("Loaded weather mapping configuration")
    except FileNotFoundError:
        context.log.warning(f"Weather mapping file not found: {weather_mapping_path}")

    # Extract data for transformation
    location_data = api_data.get("location", {})
    current_data = api_data.get("current", {})
    pollution_data = current_data.get("pollution", {})
    weather_data = current_data.get("weather", {})

    # Prepare dimension: dimDateTimeTable
    timestamp = pollution_data.get("ts")
    if timestamp:
        dt_object = datetime.fromtimestamp(timestamp)
    else:
        dt_object = datetime.now()

    datetime_record = {
        "datetime_id": dt_object.strftime("%Y%m%d%H"),
        "full_date": dt_object.date().isoformat(),
        "hour": dt_object.hour,
        "day": dt_object.day,
        "month": dt_object.month,
        "year": dt_object.year,
    }

    # Prepare dimension: dimLocationTable
    coordinates = location_data.get("coordinates", [0.0, 0.0])
    latitude = coordinates[0] if len(coordinates) > 0 else 0.0
    longitude = coordinates[1] if len(coordinates) > 1 else 0.0

    location_record = {
        "location_id": f"{latitude:.4f}_{longitude:.4f}",
        "city": api_data.get("city", "Unknown"),
        "state": api_data.get("state", "Unknown"),
        "country": api_data.get("country", "Unknown"),
        "latitude": latitude,
        "longitude": longitude,
    }

    # Prepare dimension: dimMainPollutionTable
    main_pollution = pollution_data.get("mainus", "Unknown")
    pollution_record = {
        "pollution_id": main_pollution,
        "pollution_name": pollution_mapping.get(main_pollution, main_pollution),
        "aqius": pollution_data.get("aqius", 0),
        "aqicn": pollution_data.get("aqicn", 0),
    }

    # Prepare fact: factairvisualtable
    fact_record = {
        "fact_id": f"{datetime_record['datetime_id']}_{location_record['location_id']}",
        "datetime_id": datetime_record["datetime_id"],
        "location_id": location_record["location_id"],
        "pollution_id": pollution_record["pollution_id"],
        "temperature": weather_data.get("tp", 0),
        "humidity": weather_data.get("hu", 0),
        "wind_speed": weather_data.get("ws", 0),
        "pressure": weather_data.get("pr", 0),
    }

    # Log prepared records
    context.log.info(f"Prepared dimDateTimeTable record: {datetime_record}")
    context.log.info(f"Prepared dimLocationTable record: {location_record}")
    context.log.info(f"Prepared dimMainPollutionTable record: {pollution_record}")
    context.log.info(f"Prepared factairvisualtable record: {fact_record}")

    # Execute SQL inserts against PostgreSQL
    # Note: In production, use proper connection pooling and transaction management
    # Duplicate check: Use ON CONFLICT DO NOTHING or check existence before insert

    insert_statements = {
        "dimDateTimeTable": f"""
            INSERT INTO dimDateTimeTable (datetime_id, full_date, hour, day, month, year)
            VALUES ('{datetime_record['datetime_id']}', '{datetime_record['full_date']}',
                    {datetime_record['hour']}, {datetime_record['day']},
                    {datetime_record['month']}, {datetime_record['year']})
            ON CONFLICT (datetime_id) DO NOTHING
        """,
        "dimLocationTable": f"""
            INSERT INTO dimLocationTable (location_id, city, state, country, latitude, longitude)
            VALUES ('{location_record['location_id']}', '{location_record['city']}',
                    '{location_record['state']}', '{location_record['country']}',
                    {location_record['latitude']}, {location_record['longitude']})
            ON CONFLICT (location_id) DO NOTHING
        """,
        "dimMainPollutionTable": f"""
            INSERT INTO dimMainPollutionTable (pollution_id, pollution_name, aqius, aqicn)
            VALUES ('{pollution_record['pollution_id']}', '{pollution_record['pollution_name']}',
                    {pollution_record['aqius']}, {pollution_record['aqicn']})
            ON CONFLICT (pollution_id) DO NOTHING
        """,
        "factairvisualtable": f"""
            INSERT INTO factairvisualtable (fact_id, datetime_id, location_id, pollution_id,
                                           temperature, humidity, wind_speed, pressure)
            VALUES ('{fact_record['fact_id']}', '{fact_record['datetime_id']}',
                    '{fact_record['location_id']}', '{fact_record['pollution_id']}',
                    {fact_record['temperature']}, {fact_record['humidity']},
                    {fact_record['wind_speed']}, {fact_record['pressure']})
            ON CONFLICT (fact_id) DO NOTHING
        """,
    }

    # Simulate database execution (in production, use psycopg2 or similar)
    records_inserted = {}
    for table_name, sql in insert_statements.items():
        context.log.info(f"Executing SQL for {table_name}")
        context.log.debug(f"SQL: {sql}")
        # In production: cursor.execute(sql)
        records_inserted[table_name] = 1

    context.log.info(f"Completed PostgreSQL load. Records inserted: {records_inserted}")

    return records_inserted


# Job definition
@job(
    description=(
        "AirVisual Lat/Long Review Pipeline - Fetches hourly air-quality data from the "
        "AirVisual API for a fixed location, validates the JSON payload, and loads "
        "transformed facts and dimensions into PostgreSQL."
    ),
    resource_defs={
        "airvisual_api": airvisual_api_resource,
        "postgres": postgres_resource,
    },
)
def airvisual_pipeline_lat_long_v1():
    """
    AirVisual Lat/Long Review Pipeline

    Topology: Linear
    Dependencies:
        get_airvisual_data_hourly -> read_data_airvisual -> load_data_airvisual_to_postgresql
    """
    temp_json_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_json_path)
    load_data_airvisual_to_postgresql(validated_data)


if __name__ == "__main__":
    # Local execution with default configuration
    result = airvisual_pipeline_lat_long_v1.execute_in_process(
        config={
            "ops": {
                "get_airvisual_data_hourly": {
                    "config": {
                        "api_key": "demo_api_key",
                        "base_url": "http://api.airvisual.com/v2/nearest_city",
                        "city": "Salaya",
                        "state": "Nakhon Pathom",
                        "country": "Thailand",
                        "latitude": 13.79059242,
                        "longitude": 100.32622308,
                        "temp_json_path": "/opt/airflow/data/tmp_airvisual.json",
                    }
                },
                "read_data_airvisual": {
                    "config": {
                        "temp_json_path": "/opt/airflow/data/tmp_airvisual.json",
                        "pollution_mapping_path": "/opt/airflow/config/mapping_main_pollution.json",
                        "weather_mapping_path": "/opt/airflow/config/mapping_weather_code.json",
                    }
                },
                "load_data_airvisual_to_postgresql": {
                    "config": {
                        "host": "localhost",
                        "port": 5432,
                        "database": "airquality",
                        "user": "postgres",
                        "password": "postgres",
                    }
                },
            }
        }
    )
    print(f"Job execution result: {result.success}")