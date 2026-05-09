"""
AirVisual Lat/Long Review Pipeline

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
    Field,
    In,
    OpExecutionContext,
    Out,
    Output,
    RetryPolicy,
    ResourceDefinition,
    job,
    op,
    resource,
)


class PostgresResource:
    """PostgreSQL database resource for executing queries."""

    def __init__(
        self,
        host: str,
        port: int,
        database: str,
        user: str,
        password: str,
    ):
        self.host = host
        self.port = port
        self.database = database
        self.user = user
        self.password = password
        self._connection = None

    def get_connection(self):
        """Get or create database connection."""
        if self._connection is None:
            try:
                import psycopg2

                self._connection = psycopg2.connect(
                    host=self.host,
                    port=self.port,
                    database=self.database,
                    user=self.user,
                    password=self.password,
                )
            except ImportError:
                import sqlite3

                self._connection = sqlite3.connect(":memory:")
        return self._connection

    def execute_query(
        self, query: str, params: tuple = None
    ) -> Any:
        """Execute a SQL query and return results."""
        conn = self.get_connection()
        cursor = conn.cursor()
        if params:
            cursor.execute(query, params)
        else:
            cursor.execute(query)
        conn.commit()
        return cursor

    def record_exists(self, table: str, key_field: str, key_value: Any) -> bool:
        """Check if a record already exists in the table (duplicate check)."""
        conn = self.get_connection()
        cursor = conn.cursor()
        query = f"SELECT 1 FROM {table} WHERE {key_field} = %s LIMIT 1"
        try:
            cursor.execute(query, (key_value,))
            return cursor.fetchone() is not None
        except Exception:
            return False

    def insert_record(self, table: str, data: Dict[str, Any]) -> bool:
        """Insert data into table."""
        conn = self.get_connection()
        cursor = conn.cursor()
        columns = ", ".join(data.keys())
        placeholders = ", ".join(["%s"] * len(data))
        query = f"INSERT INTO {table} ({columns}) VALUES ({placeholders})"
        cursor.execute(query, tuple(data.values()))
        conn.commit()
        return True


@resource(
    config_schema={
        "host": Field(str, default_value="localhost"),
        "port": Field(int, default_value=5432),
        "database": Field(str, default_value="airquality"),
        "user": Field(str, default_value="postgres"),
        "password": Field(str, default_value="postgres"),
    }
)
def postgres_resource(context) -> PostgresResource:
    """Resource definition for PostgreSQL connection."""
    return PostgresResource(
        host=context.resource_config["host"],
        port=context.resource_config["port"],
        database=context.resource_config["database"],
        user=context.resource_config["user"],
        password=context.resource_config["password"],
    )


@op(
    config_schema={
        "api_key": Field(
            str,
            default_value="demo",
            description="AirVisual API key",
        ),
        "city": Field(str, default_value="Salaya"),
        "state": Field(str, default_value="Nakhon Pathom"),
        "country": Field(str, default_value="Thailand"),
        "latitude": Field(float, default_value=13.79059242),
        "longitude": Field(float, default_value=100.32622308),
        "api_url": Field(
            str,
            default_value="http://api.airvisual.com/v2/nearest_city",
        ),
        "output_file": Field(
            str,
            default_value="/opt/airflow/data/tmp_airvisual.json",
        ),
    },
    retry_policy=RetryPolicy(max_retries=2, delay=300),
    out=Out(str),
)
def get_airvisual_data_hourly(context: OpExecutionContext) -> str:
    """
    Fetch hourly air-quality data from the AirVisual API.

    Mechanism: http_request - perform an HTTP request to AirVisual API
    Inputs: config/config.conf (via op config)
    Outputs: /opt/airflow/data/tmp_airvisual.json
    """
    config = context.op_config

    params = {
        "key": config["api_key"],
        "lat": config["latitude"],
        "lon": config["longitude"],
    }

    context.log.info(
        f"Fetching air quality data from AirVisual API for "
        f"{config['city']}, {config['state']}, {config['country']}"
    )

    try:
        response = requests.get(
            config["api_url"],
            params=params,
            timeout=30,
        )
        response.raise_for_status()
        data = response.json()
        context.log.info("Successfully fetched data from AirVisual API")
    except requests.RequestException as e:
        context.log.error(f"Failed to fetch data from AirVisual API: {e}")
        raise

    output_file = config["output_file"]
    os.makedirs(os.path.dirname(output_file), exist_ok=True)

    with open(output_file, "w") as f:
        json.dump(data, f, indent=2)

    context.log.info(f"Saved API response to {output_file}")
    return output_file


@op(
    ins={"input_file": In(str)},
    out=Out(Dict[str, Any]),
)
def read_data_airvisual(
    context: OpExecutionContext, input_file: str
) -> Dict[str, Any]:
    """
    Read and validate the downloaded JSON data structure.

    Mechanism: file read with validation
    Inputs: /opt/airflow/data/tmp_airvisual.json
    Outputs: validated_airvisual_data
    """
    context.log.info(f"Reading and validating data from {input_file}")

    with open(input_file, "r") as f:
        data = json.load(f)

    validation_errors = []

    if data.get("status") != "success":
        validation_errors.append(
            f"API returned non-success status: {data.get('status')}"
        )

    if "data" not in data:
        validation_errors.append("Missing 'data' field in response")
    else:
        inner_data = data["data"]

        if "location" not in inner_data:
            validation_errors.append("Missing 'location' field")

        if "current" not in inner_data:
            validation_errors.append("Missing 'current' field")
        else:
            current = inner_data["current"]
            if "pollution" not in current:
                validation_errors.append("Missing 'pollution' measurements")
            if "weather" not in current:
                validation_errors.append("Missing 'weather' measurements")

    if validation_errors:
        error_msg = "Validation errors: " + "; ".join(validation_errors)
        context.log.error(error_msg)
        raise ValueError(error_msg)

    context.log.info("Data validation successful")
    return data


@op(
    ins={"validated_data": In(Dict[str, Any])},
    config_schema={
        "mapping_pollution_file": Field(
            str,
            default_value="/opt/airflow/config/mapping_main_pollution.json",
        ),
        "mapping_weather_file": Field(
            str,
            default_value="/opt/airflow/config/mapping_weather_code.json",
        ),
    },
    required_resource_keys={"postgres"},
    out=Out(Dict[str, int]),
)
def load_data_airvisual_to_postgresql(
    context: OpExecutionContext,
    validated_data: Dict[str, Any],
) -> Dict[str, int]:
    """
    Transform validated air-quality data and load into PostgreSQL.

    Mechanism: sql_query - execute SQL against database connection
    Inputs: validated_airvisual_data, mapping files
    Outputs: factairvisualtable, dimDateTimeTable, dimLocationTable,
             dimMainPollutionTable
    """
    config = context.op_config

    try:
        with open(config["mapping_pollution_file"], "r") as f:
            pollution_mapping = json.load(f)
        context.log.info(
            f"Loaded pollution mapping from {config['mapping_pollution_file']}"
        )
    except FileNotFoundError:
        context.log.warning("Pollution mapping file not found, using defaults")
        pollution_mapping = {}

    try:
        with open(config["mapping_weather_file"], "r") as f:
            weather_mapping = json.load(f)
        context.log.info(
            f"Loaded weather mapping from {config['mapping_weather_file']}"
        )
    except FileNotFoundError:
        context.log.warning("Weather mapping file not found, using defaults")
        weather_mapping = {}

    api_data = validated_data.get("data", {})
    location = api_data.get("location", {})
    current = api_data.get("current", {})
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})

    postgres: PostgresResource = context.resources.postgres

    records_loaded = {
        "factairvisualtable": 0,
        "dimDateTimeTable": 0,
        "dimLocationTable": 0,
        "dimMainPollutionTable": 0,
    }

    timestamp = pollution.get("ts", datetime.now().timestamp())
    dt = datetime.fromtimestamp(timestamp)

    datetime_record = {
        "datetime_id": int(timestamp),
        "date": dt.strftime("%Y-%m-%d"),
        "time": dt.strftime("%H:%M:%S"),
        "hour": dt.hour,
        "day": dt.day,
        "month": dt.month,
        "year": dt.year,
    }

    if not postgres.record_exists(
        "dimDateTimeTable", "datetime_id", datetime_record["datetime_id"]
    ):
        postgres.insert_record("dimDateTimeTable", datetime_record)
        records_loaded["dimDateTimeTable"] = 1
        context.log.info("Inserted record into dimDateTimeTable")
    else:
        context.log.info("Skipped duplicate record in dimDateTimeTable")

    coordinates = location.get("coordinates", [0.0, 0.0])
    location_record = {
        "location_id": int(coordinates[0] * 10000),
        "city": api_data.get("city", "Unknown"),
        "state": api_data.get("state", "Unknown"),
        "country": api_data.get("country", "Unknown"),
        "latitude": coordinates[1] if len(coordinates) > 1 else 0.0,
        "longitude": coordinates[0] if len(coordinates) > 0 else 0.0,
    }

    if not postgres.record_exists(
        "dimLocationTable", "location_id", location_record["location_id"]
    ):
        postgres.insert_record("dimLocationTable", location_record)
        records_loaded["dimLocationTable"] = 1
        context.log.info("Inserted record into dimLocationTable")
    else:
        context.log.info("Skipped duplicate record in dimLocationTable")

    main_pollutant = pollution.get("mainus", "pm25")
    pollution_record = {
        "pollution_id": abs(hash(main_pollutant)) % 1000000,
        "pollutant_code": main_pollutant,
        "pollutant_name": pollution_mapping.get(main_pollutant, main_pollutant),
        "unit": "µg/m³",
    }

    if not postgres.record_exists(
        "dimMainPollutionTable", "pollution_id", pollution_record["pollution_id"]
    ):
        postgres.insert_record("dimMainPollutionTable", pollution_record)
        records_loaded["dimMainPollutionTable"] = 1
        context.log.info("Inserted record into dimMainPollutionTable")
    else:
        context.log.info("Skipped duplicate record in dimMainPollutionTable")

    fact_record = {
        "fact_id": int(timestamp * 1000),
        "datetime_id": datetime_record["datetime_id"],
        "location_id": location_record["location_id"],
        "pollution_id": pollution_record["pollution_id"],
        "aqi": pollution.get("aqius", 0),
        "pm25": pollution.get("pm25"),
        "pm10": pollution.get("pm10"),
        "temperature": weather.get("tp"),
        "humidity": weather.get("hu"),
        "wind_speed": weather.get("ws"),
        "weather_code": weather.get("ic"),
        "weather_description": weather_mapping.get(
            str(weather.get("ic", "")), "Unknown"
        ),
    }

    if not postgres.record_exists(
        "factAirVisualTable", "fact_id", fact_record["fact_id"]
    ):
        postgres.insert_record("factAirVisualTable", fact_record)
        records_loaded["factairvisualtable"] = 1
        context.log.info("Inserted record into factAirVisualTable")
    else:
        context.log.info("Skipped duplicate record in factAirVisualTable")

    context.log.info(f"Data loading complete. Records loaded: {records_loaded}")
    return records_loaded


@job(
    resource_defs={
        "postgres": postgres_resource,
    }
)
def airvisual_pipeline_lat_long_v1():
    """
    AirVisual Lat/Long Review Pipeline.

    Fetches hourly air-quality data from the AirVisual API for a fixed location,
    validates the JSON payload, and loads transformed facts and dimensions
    into PostgreSQL.

    Topology: Linear
    - get_airvisual_data_hourly -> read_data_airvisual
      -> load_data_airvisual_to_postgresql
    """
    api_data_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(api_data_file)
    load_data_airvisual_to_postgresql(validated_data)


if __name__ == "__main__":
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
                        "api_url": "http://api.airvisual.com/v2/nearest_city",
                        "output_file": "/opt/airflow/data/tmp_airvisual.json",
                    }
                },
                "load_data_airvisual_to_postgresql": {
                    "config": {
                        "mapping_pollution_file": (
                            "/opt/airflow/config/mapping_main_pollution.json"
                        ),
                        "mapping_weather_file": (
                            "/opt/airflow/config/mapping_weather_code.json"
                        ),
                    }
                },
            },
            "resources": {
                "postgres": {
                    "config": {
                        "host": os.environ.get("POSTGRES_HOST", "localhost"),
                        "port": int(os.environ.get("POSTGRES_PORT", "5432")),
                        "database": os.environ.get("POSTGRES_DB", "airquality"),
                        "user": os.environ.get("POSTGRES_USER", "postgres"),
                        "password": os.environ.get("POSTGRES_PASSWORD", "postgres"),
                    }
                }
            },
        }
    )

    if result.success:
        print("Pipeline executed successfully!")
    else:
        print("Pipeline execution failed!")