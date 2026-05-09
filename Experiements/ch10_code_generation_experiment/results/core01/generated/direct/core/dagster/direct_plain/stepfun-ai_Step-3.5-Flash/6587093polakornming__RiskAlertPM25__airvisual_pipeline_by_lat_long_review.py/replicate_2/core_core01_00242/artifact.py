import os
import json
import requests
from datetime import datetime
from dagster import op, job, resource, Config, RetryRequested
from dagster import RetryPolicy
from psycopg2 import connect, sql
from psycopg2.extras import execute_values

# ========== RESOURCES ==========

@resource(config_schema={
    "host": str,
    "port": int,
    "database": str,
    "user": str,
    "password": str
})
def postgres_conn(context):
    """PostgreSQL connection resource."""
    conn = connect(
        host=context.resource_config["host"],
        port=context.resource_config["port"],
        database=context.resource_config["database"],
        user=context.resource_config["user"],
        password=context.resource_config["password"]
    )
    yield conn
    conn.close()

# ========== OPS ==========

class GetAirVisualDataConfig(Config):
    api_key: str
    city: str = "Salaya"
    state: str = "Nakhon Pathom"
    country: str = "Thailand"
    latitude: float = 13.79059242
    longitude: float = 100.32622308
    output_path: str = "/opt/airflow/data/tmp_airvisual.json"

@op(
    config_schema=GetAirVisualDataConfig,
    retry_policy=RetryPolicy(
        max_retries=2,
        delay=300  # 5 minutes in seconds
    )
)
def get_airvisual_data_hourly(context) -> str:
    """
    Fetch hourly air-quality data from AirVisual API and persist as temporary JSON file.
    Implements retry policy (2 retries, 5 min delay).
    """
    config = context.op_config
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "key": config.api_key,
        "city": config.city,
        "state": config.state,
        "country": config.country,
        "lat": config.latitude,
        "lon": config.longitude
    }
    
    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        # Ensure output directory exists
        os.makedirs(os.path.dirname(config.output_path), exist_ok=True)
        
        with open(config.output_path, 'w') as f:
            json.dump(data, f, indent=2)
        
        context.log.info(f"AirVisual data saved to {config.output_path}")
        return config.output_path
    except requests.RequestException as e:
        context.log.error(f"HTTP request failed: {e}")
        raise
    except (IOError, json.JSONDecodeError) as e:
        context.log.error(f"File operation failed: {e}")
        raise

class ReadDataAirVisualConfig(Config):
    input_path: str = "/opt/airflow/data/tmp_airvisual.json"

@op(config_schema=ReadDataAirVisualConfig)
def read_data_airvisual(context) -> dict:
    """
    Read and validate downloaded JSON data structure.
    Validates presence of expected top-level keys and data payload.
    """
    config = context.op_config
    try:
        with open(config.input_path, 'r') as f:
            data = json.load(f)
        
        # Basic validation
        if "data" not in data:
            raise ValueError("Missing 'data' key in JSON payload")
        if "current" not in data["data"]:
            raise ValueError("Missing 'current' key in data payload")
        if "pollution" not in data["data"]["current"]:
            raise ValueError("Missing 'pollution' key in current payload")
        
        context.log.info("JSON structure validated successfully")
        return data
    except (FileNotFoundError, json.JSONDecodeError) as e:
        context.log.error(f"Failed to read/parse JSON: {e}")
        raise
    except ValueError as e:
        context.log.error(f"Validation error: {e}")
        raise

class LoadDataAirVisualConfig(Config):
    input_path: str = "/opt/airflow/data/tmp_airvisual.json"
    mapping_pollution_path: str = "/opt/airflow/config/mapping_main_pollution.json"
    mapping_weather_code_path: str = "/opt/airflow/config/mapping_weather_code.json"

@op(
    config_schema=LoadDataAirVisualConfig,
    required_resource_keys={"postgres_conn"}
)
def load_data_airvisual_to_postgresql(context, validated_airvisual_data: dict) -> None:
    """
    Transform validated air-quality data and load fact and dimension tables.
    Implements duplicate-check via ON CONFLICT clauses.
    """
    config = context.op_config
    conn = context.resources.postgres_conn
    cursor = conn.cursor()
    
    try:
        # Load mapping files
        with open(config.mapping_pollution_path, 'r') as f:
            pollution_mapping = json.load(f)
        with open(config.mapping_weather_code_path, 'r') as f:
            weather_mapping = json.load(f)
        
        # Extract data
        data = validated_airvisual_data["data"]
        current = data["current"]
        pollution = current["pollution"]
        weather = current.get("weather", {})
        coordinates = data.get("coordinates", {})
        
        # Prepare datetime dimension
        pollution_ts = pollution.get("ts")
        if not pollution_ts:
            raise ValueError("Missing pollution timestamp")
        dt = datetime.fromisoformat(pollution_ts.replace("Z", "+00:00"))
        
        datetime_record = {
            "datetime": dt,
            "date": dt.date(),
            "time": dt.time(),
            "hour": dt.hour,
            "day": dt.day,
            "month": dt.month,
            "year": dt.year,
            "weekday": dt.weekday(),
            "is_weekend": dt.weekday() >= 5
        }
        
        # Prepare location dimension
        location_record = {
            "city": data.get("city", ""),
            "state": data.get("state", ""),
            "country": data.get("country", ""),
            "latitude": coordinates.get("latitude", 0.0),
            "longitude": coordinates.get("longitude", 0.0),
            "timezone": data.get("timezone", "")
        }
        
        # Prepare pollution dimension
        pollution_code = pollution.get("mainus") or pollution.get("maincn", "unknown")
        pollution_info = pollution_mapping.get(pollution_code, {"id": None, "name": pollution_code})
        pollution_record = {
            "pollution_code": pollution_code,
            "pollution_name": pollution_info.get("name", pollution_code),
            "unit": "µg/m³" if pollution_code in ["pm25", "pm10"] else "ppb"
        }
        
        # Insert/Update datetime dimension
        cursor.execute("""
            INSERT INTO dimDateTimeTable 
                (datetime, date, time, hour, day, month, year, weekday, is_weekend)
            VALUES 
                (%(datetime)s, %(date)s, %(time)s, %(hour)s, %(day)s, 
                 %(month)s, %(year)s, %(weekday)s, %(is_weekend)s)
            ON CONFLICT (datetime) DO UPDATE SET
                date = EXCLUDED.date,
                time = EXCLUDED.time,
                hour = EXCLUDED.hour,
                day = EXCLUDED.day,
                month = EXCLUDED.month,
                year = EXCLUDED.year,
                weekday = EXCLUDED.weekday,
                is_weekend = EXCLUDED.is_weekend
            RETURNING datetime_id
        """, datetime_record)
        datetime_id = cursor.fetchone()[0]
        
        # Insert/Update location dimension
        cursor.execute("""
            INSERT INTO dimLocationTable 
                (city, state, country, latitude, longitude, timezone)
            VALUES 
                (%(city)s, %(state)s, %(country)s, %(latitude)s, 
                 %(longitude)s, %(timezone)s)
            ON CONFLICT (city, state, country) DO UPDATE SET
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                timezone = EXCLUDED.timezone
            RETURNING location_id
        """, location_record)
        location_id = cursor.fetchone()[0]
        
        # Insert/Update pollution dimension
        cursor.execute("""
            INSERT INTO dimMainPollutionTable 
                (pollution_code, pollution_name, unit)
            VALUES 
                (%(pollution_code)s, %(pollution_name)s, %(unit)s)
            ON CONFLICT (pollution_code) DO UPDATE SET
                pollution_name = EXCLUDED.pollution_name,
                unit = EXCLUDED.unit
            RETURNING pollution_id
        """, pollution_record)
        pollution_id = cursor.fetchone()[0]
        
        # Insert fact record with duplicate check
        aqi_us = pollution.get("aqius")
        aqi_cn = pollution.get("aqicn")
        fact_record = {
            "datetime_id": datetime_id,
            "location_id": location_id,
            "pollution_id": pollution_id,
            "aqi_us": aqi_us,
            "aqi_cn": aqi_cn,
            "pollution_ts": dt
        }
        
        cursor.execute("""
            INSERT INTO factairvisualtable 
                (datetime_id, location_id, pollution_id, aqi_us, aqi_cn, pollution_ts)
            VALUES 
                (%(datetime_id)s, %(location_id)s, %(pollution_id)s, 
                 %(aqi_us)s, %(aqi_cn)s, %(pollution_ts)s)
            ON CONFLICT (datetime_id, location_id, pollution_id) DO UPDATE SET
                aqi_us = EXCLUDED.aqi_us,
                aqi_cn = EXCLUDED.aqi_cn,
                pollution_ts = EXCLUDED.pollution_ts
        """, fact_record)
        
        conn.commit()
        context.log.info(
            f"Loaded fact record: datetime_id={datetime_id}, "
            f"location_id={location_id}, pollution_id={pollution_id}"
        )
        
    except Exception as e:
        conn.rollback()
        context.log.error(f"Database operation failed: {e}")
        raise
    finally:
        cursor.close()

# ========== JOB ==========

@job(
    resource_defs={"postgres_conn": postgres_conn}
)
def airvisual_pipeline_lat_long_v1():
    """
    AirVisual Lat/Long Review Pipeline
    Fetches hourly air-quality data, validates JSON, and loads into PostgreSQL.
    """
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated_data)

# ========== LOCAL EXECUTION ==========

if __name__ == '__main__':
    # Example run config for local execution
    run_config = {
        "resources": {
            "postgres_conn": {
                "config": {
                    "host": "localhost",
                    "port": 5432,
                    "database": "airvisual_db",
                    "user": "postgres",
                    "password": "postgres"
                }
            }
        },
        "ops": {
            "get_airvisual_data_hourly": {
                "config": {
                    "api_key": "YOUR_API_KEY_HERE"  # Replace with actual API key
                }
            }
        }
    }
    
    airvisual_pipeline_lat_long_v1.execute_in_process(run_config=run_config)