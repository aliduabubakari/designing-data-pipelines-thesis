import json
import os
from typing import Dict, Any

import requests
from dagster import (
    Config,
    OpExecutionContext,
    job,
    op,
    resource,
    Field,
    String,
    Int,
    Float,
    Bool,
    make_values_resource,
)
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError


class AirVisualConfig(Config):
    city: str = "Salaya"
    state: str = "Nakhon Pathom"
    country: str = "Thailand"
    latitude: float = 13.79059242
    longitude: float = 100.32622308
    api_key: str = "YOUR_API_KEY"
    base_url: str = "http://api.airvisual.com/v2/nearest_city"
    tmp_json_path: str = "/opt/airflow/data/tmp_airvisual.json"
    mapping_pollution_path: str = "/opt/airflow/config/mapping_main_pollution.json"
    mapping_weather_path: str = "/opt/airflow/config/mapping_weather_code.json"


class PostgresConfig(Config):
    host: str = "localhost"
    port: int = 5432
    database: str = "airquality"
    user: str = "postgres"
    password: str = "postgres"
    schema: str = "public"


@resource(config_schema=PostgresConfig.to_config_schema())
def postgres_resource(context):
    config = PostgresConfig(**context.resource_config)
    conn_str = (
        f"postgresql://{config.user}:{config.password}@"
        f"{config.host}:{config.port}/{config.database}"
    )
    engine = create_engine(conn_str)
    return engine


@op(retry_policy={"max_retries": 2, "delay": 300})
def get_airvisual_data_hourly(context: OpExecutionContext, config: AirVisualConfig):
    """Fetch hourly air-quality data from AirVisual API and save as JSON."""
    params = {
        "lat": config.latitude,
        "lon": config.longitude,
        "key": config.api_key,
    }
    context.log.info(
        f"Fetching data for {config.city}, {config.state}, {config.country}"
    )
    try:
        response = requests.get(config.base_url, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
    except requests.exceptions.RequestException as e:
        context.log.error(f"API request failed: {e}")
        raise

    os.makedirs(os.path.dirname(config.tmp_json_path), exist_ok=True)
    with open(config.tmp_json_path, "w") as f:
        json.dump(data, f, indent=2)
    context.log.info(f"Data saved to {config.tmp_json_path}")
    return config.tmp_json_path


@op
def read_data_airvisual(context: OpExecutionContext, json_path: str):
    """Read and validate the downloaded JSON data structure."""
    try:
        with open(json_path, "r") as f:
            data = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError) as e:
        context.log.error(f"Failed to read or parse JSON file: {e}")
        raise

    required_keys = ["status", "data"]
    if not all(key in data for key in required_keys):
        raise ValueError(f"Missing required keys in JSON: {required_keys}")

    if data.get("status") != "success":
        raise ValueError(f"API returned non-success status: {data.get('status')}")

    context.log.info("JSON data validated successfully.")
    return data


@op(required_resource_keys={"postgres"})
def load_data_airvisual_to_postgresql(
    context: OpExecutionContext,
    validated_data: Dict[str, Any],
    config: AirVisualConfig,
):
    """Transform validated air-quality data and load fact and dimension tables."""
    engine = context.resources.postgres
    data = validated_data.get("data", {})

    try:
        with open(config.mapping_pollution_path, "r") as f:
            pollution_mapping = json.load(f)
    except FileNotFoundError:
        context.log.warning(
            f"Pollution mapping file not found: {config.mapping_pollution_path}"
        )
        pollution_mapping = {}

    try:
        with open(config.mapping_weather_path, "r") as f:
            weather_mapping = json.load(f)
    except FileNotFoundError:
        context.log.warning(
            f"Weather mapping file not found: {config.mapping_weather_path}"
        )
        weather_mapping = {}

    current = data.get("current", {})
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})

    location_data = {
        "city": data.get("city", config.city),
        "state": data.get("state", config.state),
        "country": data.get("country", config.country),
        "latitude": data.get("location", {}).get("coordinates", [0, 0])[1],
        "longitude": data.get("location", {}).get("coordinates", [0, 0])[0],
    }

    ts = pollution.get("ts")
    if ts:
        dt_data = {
            "timestamp": ts,
            "year": ts.year if hasattr(ts, "year") else 2024,
            "month": ts.month if hasattr(ts, "month") else 1,
            "day": ts.day if hasattr(ts, "day") else 1,
            "hour": ts.hour if hasattr(ts, "hour") else 0,
        }
    else:
        dt_data = {
            "timestamp": "2024-01-01 00:00:00",
            "year": 2024,
            "month": 1,
            "day": 1,
            "hour": 0,
        }

    main_pollution_data = {
        "aqius": pollution.get("aqius"),
        "mainus": pollution.get("mainus"),
        "aqicn": pollution.get("aqicn"),
        "maincn": pollution.get("maincn"),
        "mapped_name": pollution_mapping.get(pollution.get("mainus", ""), ""),
    }

    fact_data = {
        "location_id": 1,
        "datetime_id": 1,
        "pollution_id": 1,
        "temperature": weather.get("tp"),
        "humidity": weather.get("hu"),
        "pressure": weather.get("pr"),
        "wind_speed": weather.get("ws"),
        "wind_direction": weather.get("wd"),
        "weather_code": weather.get("ic"),
        "weather_mapped": weather_mapping.get(weather.get("ic", ""), ""),
    }

    with engine.connect() as conn:
        trans = conn.begin()
        try:
            conn.execute(
                text(
                    """
                INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
                VALUES (:city, :state, :country, :latitude, :longitude)
                ON CONFLICT DO NOTHING
                """
                ),
                location_data,
            )

            conn.execute(
                text(
                    """
                INSERT INTO dimDateTimeTable (timestamp, year, month, day, hour)
                VALUES (:timestamp, :year, :month, :day, :hour)
                ON CONFLICT DO NOTHING
                """
                ),
                dt_data,
            )

            conn.execute(
                text(
                    """
                INSERT INTO dimMainPollutionTable (aqius, mainus, aqicn, maincn, mapped_name)
                VALUES (:aqius, :mainus, :aqicn, :maincn, :mapped_name)
                ON CONFLICT DO NOTHING
                """
                ),
                main_pollution_data,
            )

            conn.execute(
                text(
                    """
                INSERT INTO factairvisualtable (
                    location_id, datetime_id, pollution_id,
                    temperature, humidity, pressure, wind_speed, wind_direction,
                    weather_code, weather_mapped
                )
                VALUES (
                    :location_id, :datetime_id, :pollution_id,
                    :temperature, :humidity, :pressure, :wind_speed, :wind_direction,
                    :weather_code, :weather_mapped
                )
                ON CONFLICT DO NOTHING
                """
                ),
                fact_data,
            )
            trans.commit()
            context.log.info("Data loaded successfully into PostgreSQL.")
        except SQLAlchemyError as e:
            trans.rollback()
            context.log.error(f"Database error: {e}")
            raise

    return {
        "factairvisualtable": 1,
        "dimDateTimeTable": 1,
        "dimLocationTable": 1,
        "dimMainPollutionTable": 1,
    }


@job(resource_defs={"postgres": postgres_resource})
def airvisual_pipeline_lat_long_v1():
    json_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(json_path)
    load_data_airvisual_to_postgresql(validated_data)


if __name__ == "__main__":
    result = airvisual_pipeline_lat_long_v1.execute_in_process(
        run_config={
            "ops": {
                "get_airvisual_data_hourly": {
                    "config": {
                        "api_key": os.getenv("AIRVISUAL_API_KEY", "demo_key"),
                    }
                }
            },
            "resources": {
                "postgres": {
                    "config": {
                        "host": os.getenv("PGHOST", "localhost"),
                        "port": os.getenv("PGPORT", 5432),
                        "database": os.getenv("PGDATABASE", "airquality"),
                        "user": os.getenv("PGUSER", "postgres"),
                        "password": os.getenv("PGPASSWORD", "postgres"),
                    }
                }
            },
        }
    )