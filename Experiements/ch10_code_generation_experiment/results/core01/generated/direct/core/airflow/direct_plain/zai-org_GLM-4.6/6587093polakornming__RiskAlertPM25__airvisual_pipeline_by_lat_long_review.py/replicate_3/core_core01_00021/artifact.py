from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from typing import Any, Dict

import requests
from airflow.decorators import dag, task
from airflow.models.dag import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

@dag(
    dag_id="airvisual_pipeline_lat_long_v1",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["environmental_monitoring", "airvisual"],
    description="Fetch hourly air-quality data from AirVisual API, validate, and load to PostgreSQL",
)
def airvisual_lat_long_review_pipeline():
    """
    AirVisual Lat/Long Review Pipeline
    
    Fetches hourly air-quality data from the AirVisual API for a fixed location,
    validates the JSON payload, and loads transformed facts and dimensions into PostgreSQL.
    """

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def get_airvisual_data_hourly() -> str:
        """
        Fetch hourly air-quality data from the AirVisual API and persist it as a temporary JSON file.
        
        Returns:
            str: Path to the temporary JSON file
        """
        import configparser
        
        # Read configuration
        config_path = "/opt/airflow/config/config.conf"
        config = configparser.ConfigParser()
        config.read(config_path)
        
        api_key = config.get("airvisual", "api_key", fallback="")
        
        # API parameters
        params = {
            "lat": 13.79059242,
            "lon": 100.32622308,
            "key": api_key
        }
        
        # Make API request
        api_url = "http://api.airvisual.com/v2/nearest_city"
        response = requests.get(api_url, params=params)
        response.raise_for_status()
        
        # Save to temporary file
        temp_file_path = "/opt/airflow/data/tmp_airvisual.json"
        os.makedirs(os.path.dirname(temp_file_path), exist_ok=True)
        
        with open(temp_file_path, "w") as f:
            json.dump(response.json(), f, indent=2)
        
        return temp_file_path

    @task
    def read_data_airvisual(temp_file_path: str) -> Dict[str, Any]:
        """
        Read and validate the downloaded JSON data structure.
        
        Args:
            temp_file_path: Path to the temporary JSON file
            
        Returns:
            Dict: Validated airvisual data
        """
        with open(temp_file_path, "r") as f:
            data = json.load(f)
        
        # Basic validation
        if "data" not in data:
            raise ValueError("Invalid API response: missing 'data' field")
        
        if "current" not in data["data"]:
            raise ValueError("Invalid API response: missing 'current' field")
        
        return data

    @task
    def load_data_airvisual_to_postgresql(airvisual_data: Dict[str, Any]) -> None:
        """
        Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
        
        Args:
            airvisual_data: Validated airvisual data dictionary
        """
        # Load mapping files
        pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
        weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"
        
        with open(pollution_mapping_path, "r") as f:
            pollution_mapping = json.load(f)
        
        with open(weather_mapping_path, "r") as f:
            weather_mapping = json.load(f)
        
        # Extract data
        current_data = airvisual_data["data"]["current"]
        pollution = current_data["pollution"]
        weather = current_data["weather"]
        location = airvisual_data["data"].get("location", {})
        
        # Initialize PostgreSQL hook
        postgres_hook = PostgresHook(postgres_conn_id="postgres_conn")
        
        # Insert into dimDateTimeTable
        timestamp = datetime.fromisoformat(pollution["ts"].replace("Z", "+00:00"))
        dim_datetime_sql = """
            INSERT INTO dimDateTimeTable (datetime_key, date, time, hour, day, month, year)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime_key) DO NOTHING
        """
        datetime_key = int(timestamp.strftime("%Y%m%d%H%M"))
        postgres_hook.run(
            dim_datetime_sql,
            parameters=(
                datetime_key,
                timestamp.date(),
                timestamp.time(),
                timestamp.hour,
                timestamp.day,
                timestamp.month,
                timestamp.year,
            ),
        )
        
        # Insert into dimLocationTable
        dim_location_sql = """
            INSERT INTO dimLocationTable (location_key, city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_key) DO NOTHING
        """
        location_key = hash(f"{location.get('city', '')}{location.get('state', '')}{location.get('country', '')}")
        postgres_hook.run(
            dim_location_sql,
            parameters=(
                location_key,
                location.get("city", "Salaya"),
                location.get("state", "Nakhon Pathom"),
                location.get("country", "Thailand"),
                13.79059242,
                100.32622308,
            ),
        )
        
        # Insert into dimMainPollutionTable
        main_pollutant = pollution.get("main", "pm25")
        pollution_info = pollution_mapping.get(main_pollutant, {"name": main_pollutant, "description": "Unknown"})
        
        dim_pollution_sql = """
            INSERT INTO dimMainPollutionTable (pollution_key, pollution_code, pollution_name, description)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (pollution_key) DO NOTHING
        """
        pollution_key = hash(main_pollutant)
        postgres_hook.run(
            dim_pollution_sql,
            parameters=(
                pollution_key,
                main_pollutant,
                pollution_info.get("name", main_pollutant),
                pollution_info.get("description", "Unknown"),
            ),
        )
        
        # Insert into factAirVisualTable
        fact_sql = """
            INSERT INTO factAirVisualTable (
                datetime_key, location_key, pollution_key,
                aqius, aqicn, main_pollutant,
                temperature, pressure, humidity, wind_speed, wind_direction,
                weather_icon, weather_code
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        postgres_hook.run(
            fact_sql,
            parameters=(
                datetime_key,
                location_key,
                pollution_key,
                pollution.get("aqius", 0),
                pollution.get("aqicn", 0),
                main_pollutant,
                weather.get("tp", 0),
                weather.get("pr", 0),
                weather.get("hu", 0),
                weather.get("ws", 0),
                weather.get("wd", 0),
                weather.get("ic", ""),
                weather.get("wu", 0),
            ),
        )

    # Define task dependencies
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated_data)

# Instantiate the DAG
airvisual_lat_long_review_pipeline()