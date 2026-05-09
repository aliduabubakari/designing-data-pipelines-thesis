import json
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, List

import requests
from dagster import (
    op,
    job,
    Out,
    In,
    configured,
    OpExecutionContext,
    Failure,
    retry,
    RetryPolicy,
)


@op(
    out=Out(str),
    retry_policy=RetryPolicy(max_retries=2, delay=300),  # 5 minutes delay
    required_resource_keys={"config"},
)
def get_airvisual_data_hourly(context: OpExecutionContext) -> str:
    """Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file."""
    config = context.resources.config
    
    # API parameters
    params = {
        "lat": config.get("LATITUDE", "13.79059242"),
        "lon": config.get("LONGITUDE", "100.32622308"),
        "key": config.get("API_KEY", ""),
    }
    
    # API endpoint
    url = "http://api.airvisual.com/v2/nearest_city"
    
    try:
        # Make HTTP request
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        
        # Ensure data directory exists
        data_dir = Path("/opt/airflow/data")
        data_dir.mkdir(parents=True, exist_ok=True)
        
        # Write to temporary file
        temp_file_path = data_dir / "tmp_airvisual.json"
        with open(temp_file_path, "w") as f:
            json.dump(data, f, indent=2)
        
        context.log.info(f"Successfully fetched and saved data to {temp_file_path}")
        return str(temp_file_path)
        
    except requests.RequestException as e:
        raise Failure(f"Failed to fetch data from AirVisual API: {str(e)}")
    except Exception as e:
        raise Failure(f"Error processing AirVisual data: {str(e)}")


@op(
    out=Out(Dict[str, Any]),
    ins={"temp_file_path": In(str)},
)
def read_data_airvisual(context: OpExecutionContext, temp_file_path: str) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    try:
        # Read the temporary JSON file
        with open(temp_file_path, "r") as f:
            data = json.load(f)
        
        # Basic validation
        if not isinstance(data, dict):
            raise ValueError("Invalid JSON structure: expected dictionary")
        
        if "data" not in data:
            raise ValueError("Invalid JSON structure: missing 'data' field")
        
        if "current" not in data["data"]:
            raise ValueError("Invalid JSON structure: missing 'current' field")
        
        context.log.info("Successfully validated AirVisual data structure")
        return data
        
    except FileNotFoundError:
        raise Failure(f"Temporary file not found: {temp_file_path}")
    except json.JSONDecodeError as e:
        raise Failure(f"Invalid JSON format: {str(e)}")
    except Exception as e:
        raise Failure(f"Error reading AirVisual data: {str(e)}")


@op(
    ins={
        "validated_data": In(Dict[str, Any]),
        "temp_file_path": In(str),
    },
    required_resource_keys={"postgres_db"},
)
def load_data_airvisual_to_postgresql(
    context: OpExecutionContext,
    validated_data: Dict[str, Any],
    temp_file_path: str,
) -> None:
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    
    # Load mapping files
    try:
        with open("/opt/airflow/config/mapping_main_pollution.json", "r") as f:
            pollution_mapping = json.load(f)
        
        with open("/opt/airflow/config/mapping_weather_code.json", "r") as f:
            weather_mapping = json.load(f)
    except Exception as e:
        raise Failure(f"Error loading mapping files: {str(e)}")
    
    # Extract data
    current_data = validated_data["data"]["current"]
    pollution = current_data.get("pollution", {})
    weather = current_data.get("weather", {})
    location = validated_data["data"].get("location", {})
    
    # Get database connection
    conn = context.resources.postgres_db.get_connection()
    
    try:
        with conn.cursor() as cursor:
            # Insert into dimLocationTable (check for duplicates)
            location_id = None
            cursor.execute(
                """
                SELECT location_id FROM dimLocationTable 
                WHERE latitude = %s AND longitude = %s
                """,
                (location.get("coordinates", {}).get("lat"), 
                 location.get("coordinates", {}).get("lon"))
            )
            result = cursor.fetchone()
            
            if result:
                location_id = result[0]
            else:
                cursor.execute(
                    """
                    INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING location_id
                    """,
                    (
                        location.get("city"),
                        location.get("state"),
                        location.get("country"),
                        location.get("coordinates", {}).get("lat"),
                        location.get("coordinates", {}).get("lon")
                    )
                )
                location_id = cursor.fetchone()[0]
            
            # Insert into dimDateTimeTable
            timestamp = datetime.fromisoformat(current_data.get("ts", "").replace("Z", "+00:00"))
            cursor.execute(
                """
                INSERT INTO dimDateTimeTable (timestamp, hour, day, month, year)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (timestamp) DO NOTHING
                RETURNING datetime_id
                """,
                (timestamp, timestamp.hour, timestamp.day, timestamp.month, timestamp.year)
            )
            result = cursor.fetchone()
            datetime_id = result[0] if result else None
            
            # Get datetime_id if it already exists
            if not datetime_id:
                cursor.execute(
                    "SELECT datetime_id FROM dimDateTimeTable WHERE timestamp = %s",
                    (timestamp,)
                )
                datetime_id = cursor.fetchone()[0]
            
            # Insert into dimMainPollutionTable
            main_pollutant = pollution.get("mainus", "pm25")
            pollution_info = pollution_mapping.get(main_pollutant, {"name": main_pollutant, "description": ""})
            
            cursor.execute(
                """
                INSERT INTO dimMainPollutionTable (pollution_code, name, description)
                VALUES (%s, %s, %s)
                ON CONFLICT (pollution_code) DO NOTHING
                RETURNING pollution_id
                """,
                (main_pollutant, pollution_info.get("name"), pollution_info.get("description"))
            )
            result = cursor.fetchone()
            pollution_id = result[0] if result else None
            
            # Get pollution_id if it already exists
            if not pollution_id:
                cursor.execute(
                    "SELECT pollution_id FROM dimMainPollutionTable WHERE pollution_code = %s",
                    (main_pollutant,)
                )
                pollution_id = cursor.fetchone()[0]
            
            # Insert into factairvisualtable
            cursor.execute(
                """
                INSERT INTO factairvisualtable 
                (location_id, datetime_id, pollution_id, aqius, aqicn, pm25, pm10, o3, no2, so2, co, temperature, pressure, humidity, visibility, uv_index, weather_code)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (location_id, datetime_id) DO NOTHING
                """,
                (
                    location_id,
                    datetime_id,
                    pollution_id,
                    pollution.get("aqius"),
                    pollution.get("aqicn"),
                    pollution.get("p2", {}).get("v"),
                    pollution.get("p1", {}).get("v"),
                    pollution.get("o3", {}).get("v"),
                    pollution.get("n2", {}).get("v"),
                    pollution.get("s2", {}).get("v"),
                    pollution.get("co", {}).get("v"),
                    weather.get("tp"),
                    weather.get("pr"),
                    weather.get("hu"),
                    weather.get("ic"),
                    weather.get("uv"),
                    weather.get("ic")
                )
            )
            
            conn.commit()
            context.log.info("Successfully loaded data into PostgreSQL tables")
            
    except Exception as e:
        conn.rollback()
        raise Failure(f"Error loading data to PostgreSQL: {str(e)}")
    finally:
        conn.close()
    
    # Clean up temporary file
    try:
        os.remove(temp_file_path)
        context.log.info(f"Cleaned up temporary file: {temp_file_path}")
    except Exception as e:
        context.log.warning(f"Failed to clean up temporary file: {str(e)}")


@job
def airvisual_pipeline_lat_long_v1():
    """AirVisual Lat/Long Review Pipeline - Fetch air-quality data and load to PostgreSQL."""
    temp_file_path = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file_path)
    load_data_airvisual_to_postgresql(validated_data, temp_file_path)


# Configuration resource stub
class ConfigResource:
    def __init__(self, config_path: str = "config/config.conf"):
        self.config_path = config_path
        self._config = self._load_config()
    
    def _load_config(self) -> Dict[str, str]:
        """Load configuration from file."""
        config = {}
        try:
            if os.path.exists(self.config_path):
                with open(self.config_path, "r") as f:
                    for line in f:
                        if "=" in line and not line.strip().startswith("#"):
                            key, value = line.strip().split("=", 1)
                            config[key.strip()] = value.strip()
        except Exception:
            pass  # Use defaults if config file fails
        
        # Set defaults
        defaults = {
            "LATITUDE": "13.79059242",
            "LONGITUDE": "100.32622308",
            "CITY": "Salaya",
            "STATE": "Nakhon Pathom",
            "COUNTRY": "Thailand",
            "API_KEY": "",
        }
        
        for key, value in defaults.items():
            config.setdefault(key, value)
        
        return config
    
    def get(self, key: str, default: str = None) -> str:
        return self._config.get(key, default)


# PostgreSQL resource stub
class PostgresResource:
    def __init__(self, connection_string: str = "postgresql://user:password@localhost/airvisual"):
        self.connection_string = connection_string
    
    def get_connection(self):
        import psycopg2
        return psycopg2.connect(self.connection_string)


# Configure the job with resources
@configured(airvisual_pipeline_lat_long_v1)
def airvisual_pipeline_configured():
    return {
        "resources": {
            "config": {
                "config": {"config_path": "config/config.conf"}
            },
            "postgres_db": {
                "config": {"connection_string": "postgresql://user:password@localhost/airvisual"}
            }
        }
    }


if __name__ == "__main__":
    # Define resources for local execution
    from dagster import build_in_process_job_context
    
    resources = {
        "config": ConfigResource(),
        "postgres_db": PostgresResource(),
    }
    
    with build_in_process_job_context(
        job=airvisual_pipeline_lat_long_v1, 
        resources=resources
    ) as context:
        airvisual_pipeline_lat_long_v1.execute_in_process(context)