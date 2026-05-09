import json
import os
from typing import Dict, Any, Optional

import requests
from dagster import (
    job,
    op,
    OpExecutionContext,
    RetryPolicy,
    resource,
    Field,
    String,
    Int,
    make_values_resource,
)
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError


@resource(
    config_schema={
        "api_key": Field(String, description="AirVisual API key"),
        "base_url": Field(
            String,
            default_value="http://api.airvisual.com/v2/nearest_city",
            description="AirVisual API base URL",
        ),
        "city": Field(String, default_value="Salaya", description="City name"),
        "state": Field(String, default_value="Nakhon Pathom", description="State name"),
        "country": Field(String, default_value="Thailand", description="Country name"),
        "latitude": Field(float, default_value=13.79059242, description="Latitude"),
        "longitude": Field(float, default_value=100.32622308, description="Longitude"),
    }
)
def airvisual_api_resource(context):
    return context.resource_config


@resource(
    config_schema={
        "connection_string": Field(
            String,
            description="PostgreSQL connection string",
            default_value="postgresql://user:password@localhost:5432/airquality",
        )
    }
)
def postgres_resource(context):
    return create_engine(context.resource_config["connection_string"])


@resource(
    config_schema={
        "temp_file_path": Field(
            String,
            default_value="/opt/airflow/data/tmp_airvisual.json",
            description="Path to temporary JSON file",
        ),
        "pollution_mapping_path": Field(
            String,
            default_value="/opt/airflow/config/mapping_main_pollution.json",
            description="Path to pollution mapping file",
        ),
        "weather_mapping_path": Field(
            String,
            default_value="/opt/airflow/config/mapping_weather_code.json",
            description="Path to weather code mapping file",
        ),
    }
)
def file_system_resource(context):
    return context.resource_config


@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300),
    required_resource_keys={"airvisual_api", "file_system"},
)
def get_airvisual_data_hourly(context: OpExecutionContext) -> str:
    """Fetch hourly air-quality data from AirVisual API and save as temporary JSON file."""
    api_resource = context.resources.airvisual_api
    fs_resource = context.resources.file_system

    params = {
        "key": api_resource["api_key"],
        "city": api_resource["city"],
        "state": api_resource["state"],
        "country": api_resource["country"],
        "lat": api_resource["latitude"],
        "lon": api_resource["longitude"],
    }

    try:
        response = requests.get(api_resource["base_url"], params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
    except requests.exceptions.RequestException as e:
        context.log.error(f"API request failed: {e}")
        raise
    except json.JSONDecodeError as e:
        context.log.error(f"Failed to parse JSON response: {e}")
        raise

    temp_file_path = fs_resource["temp_file_path"]
    os.makedirs(os.path.dirname(temp_file_path), exist_ok=True)

    with open(temp_file_path, "w") as f:
        json.dump(data, f, indent=2)

    context.log.info(f"Data saved to {temp_file_path}")
    return temp_file_path


@op(required_resource_keys={"file_system"})
def read_data_airvisual(context: OpExecutionContext, temp_file_path: str) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    fs_resource = context.resources.file_system

    if not os.path.exists(temp_file_path):
        raise FileNotFoundError(f"Temporary file not found: {temp_file_path}")

    with open(temp_file_path, "r") as f:
        try:
            data = json.load(f)
        except json.JSONDecodeError as e:
            context.log.error(f"Invalid JSON in file {temp_file_path}: {e}")
            raise

    required_fields = ["status", "data"]
    if not all(field in data for field in required_fields):
        raise ValueError(f"Missing required fields in data. Expected: {required_fields}")

    if data["status"] != "success":
        raise ValueError(f"API returned non-success status: {data['status']}")

    context.log.info("Data validation successful")
    return data


@op(required_resource_keys={"postgres", "file_system"})
def load_data_airvisual_to_postgresql(
    context: OpExecutionContext, airvisual_data: Dict[str, Any]
) -> Dict[str, int]:
    """Transform validated air-quality data and load fact and dimension tables."""
    postgres_engine = context.resources.postgres
    fs_resource = context.resources.file_system

    data = airvisual_data.get("data", {})

    try:
        with postgres_engine.connect() as conn:
            with conn.begin():
                location_id = _load_dim_location(conn, data)
                datetime_id = _load_dim_datetime(conn, data)
                pollution_id = _load_dim_main_pollution(
                    conn, data, fs_resource["pollution_mapping_path"]
                )
                fact_id = _load_fact_airvisual(
                    conn, data, location_id, datetime_id, pollution_id
                )

                context.log.info("Data loaded successfully into PostgreSQL")
                return {
                    "fact_records": 1,
                    "dim_location_records": 1,
                    "dim_datetime_records": 1,
                    "dim_pollution_records": 1,
                }

    except SQLAlchemyError as e:
        context.log.error(f"Database error: {e}")
        raise
    except Exception as e:
        context.log.error(f"Error during data loading: {e}")
        raise


def _load_dim_location(conn, data: Dict[str, Any]) -> int:
    """Load location dimension data."""
    city = data.get("city", "")
    state = data.get("state", "")
    country = data.get("country", "")
    location = data.get("location", {})

    query = text(
        """
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (:city, :state, :country, :latitude, :longitude)
        ON CONFLICT (city, state, country) DO UPDATE SET
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude
        RETURNING location_id
        """
    )

    result = conn.execute(
        query,
        {
            "city": city,
            "state": state,
            "country": country,
            "latitude": location.get("coordinates", {}).get("latitude"),
            "longitude": location.get("coordinates", {}).get("longitude"),
        },
    )
    return result.scalar()


def _load_dim_datetime(conn, data: Dict[str, Any]) -> int:
    """Load datetime dimension data."""
    current = data.get("current", {})
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})

    query = text(
        """
        INSERT INTO dimDateTimeTable (
            timestamp, year, month, day, hour, minute, second,
            pollution_ts, weather_ts
        )
        VALUES (
            CURRENT_TIMESTAMP,
            EXTRACT(YEAR FROM CURRENT_TIMESTAMP),
            EXTRACT(MONTH FROM CURRENT_TIMESTAMP),
            EXTRACT(DAY FROM CURRENT_TIMESTAMP),
            EXTRACT(HOUR FROM CURRENT_TIMESTAMP),
            EXTRACT(MINUTE FROM CURRENT_TIMESTAMP),
            EXTRACT(SECOND FROM CURRENT_TIMESTAMP),
            TO_TIMESTAMP(:pollution_ts),
            TO_TIMESTAMP(:weather_ts)
        )
        RETURNING datetime_id
        """
    )

    result = conn.execute(
        query,
        {
            "pollution_ts": pollution.get("ts"),
            "weather_ts": weather.get("ts"),
        },
    )
    return result.scalar()


def _load_dim_main_pollution(conn, data: Dict[str, Any], mapping_path: str) -> int:
    """Load pollution dimension data with mapping."""
    current = data.get("current", {})
    pollution = current.get("pollution", {})

    aqius = pollution.get("aqius", 0)
    mainus = pollution.get("mainus", "")

    mapped_value = mainus
    if os.path.exists(mapping_path):
        try:
            with open(mapping_path, "r") as f:
                mapping = json.load(f)
                mapped_value = mapping.get(mainus, mainus)
        except (json.JSONDecodeError, IOError):
            pass

    query = text(
        """
        INSERT INTO dimMainPollutionTable (pollution_level, main_pollutant, mapped_pollutant)
        VALUES (:aqius, :mainus, :mapped_value)
        ON CONFLICT (main_pollutant) DO UPDATE SET
            pollution_level = EXCLUDED.pollution_level,
            mapped_pollutant = EXCLUDED.mapped_pollutant
        RETURNING pollution_id
        """
    )

    result = conn.execute(
        query,
        {
            "aqius": aqius,
            "mainus": mainus,
            "mapped_value": mapped_value,
        },
    )
    return result.scalar()


def _load_fact_airvisual(
    conn,
    data: Dict[str, Any],
    location_id: int,
    datetime_id: int,
    pollution_id: int,
) -> int:
    """Load fact table data."""
    current = data.get("current", {})
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})

    query = text(
        """
        INSERT INTO factairvisualtable (
            location_id, datetime_id, pollution_id,
            aqius, aqicn, temperature, pressure,
            humidity, wind_speed, wind_direction,
            icon_code, weather_description
        )
        VALUES (
            :location_id, :datetime_id, :pollution_id,
            :aqius, :aqicn, :temperature, :pressure,
            :humidity, :wind_speed, :wind_direction,
            :icon_code, :weather_description
        )
        ON CONFLICT (location_id, datetime_id) DO NOTHING
        RETURNING fact_id
        """
    )

    result = conn.execute(
        query,
        {
            "location_id": location_id,
            "datetime_id": datetime_id,
            "pollution_id": pollution_id,
            "aqius": pollution.get("aqius"),
            "aqicn": pollution.get("aqicn"),
            "temperature": weather.get("tp"),
            "pressure": weather.get("pr"),
            "humidity": weather.get("hu"),
            "wind_speed": weather.get("ws"),
            "wind_direction": weather.get("wd"),
            "icon_code": weather.get("ic"),
            "weather_description": weather.get("description", ""),
        },
    )
    return result.scalar() if result.rowcount > 0 else None


@job(
    resource_defs={
        "airvisual_api": airvisual_api_resource,
        "postgres": postgres_resource,
        "file_system": file_system_resource,
    }
)
def airvisual_pipeline_lat_long_v1():
    """Fetch hourly air-quality data from AirVisual API and load into PostgreSQL."""
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated_data)


if __name__ == "__main__":
    result = airvisual_pipeline_lat_long_v1.execute_in_process(
        run_config={
            "resources": {
                "airvisual_api": {
                    "config": {
                        "api_key": "your_api_key_here",
                    }
                },
                "postgres": {
                    "config": {
                        "connection_string": "postgresql://user:password@localhost:5432/airquality",
                    }
                },
                "file_system": {
                    "config": {
                        "temp_file_path": "/tmp/tmp_airvisual.json",
                        "pollution_mapping_path": "mapping_main_pollution.json",
                        "weather_mapping_path": "mapping_weather_code.json",
                    }
                },
            }
        }
    )
    print(f"Pipeline execution result: {result.success}")