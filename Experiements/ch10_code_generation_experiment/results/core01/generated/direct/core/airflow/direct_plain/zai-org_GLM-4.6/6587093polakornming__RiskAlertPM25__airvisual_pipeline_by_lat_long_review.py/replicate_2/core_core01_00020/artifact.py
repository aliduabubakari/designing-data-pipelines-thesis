from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from typing import Dict, Any

import requests
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def get_airvisual_data_hourly(**context) -> None:
    """Fetch hourly air-quality data from AirVisual API and save to temporary JSON file."""
    # Load configuration
    config_path = "/opt/airflow/config/config.conf"
    with open(config_path, "r") as f:
        config = json.load(f)
    
    api_key = config.get("api_key")
    if not api_key:
        raise ValueError("API key not found in config file")
    
    # API parameters
    params = {
        "lat": 13.79059242,
        "lon": 100.32622308,
        "key": api_key
    }
    
    # Make API request
    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    # Save response to temporary file
    os.makedirs("/opt/airflow/data", exist_ok=True)
    temp_file_path = "/opt/airflow/data/tmp_airvisual.json"
    with open(temp_file_path, "w") as f:
        json.dump(response.json(), f)
    
    print(f"AirVisual data saved to {temp_file_path}")

def read_data_airvisual(**context) -> Dict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    temp_file_path = "/opt/airflow/data/tmp_airvisual.json"
    
    if not os.path.exists(temp_file_path):
        raise FileNotFoundError(f"Temporary file not found: {temp_file_path}")
    
    with open(temp_file_path, "r") as f:
        data = json.load(f)
    
    # Basic validation
    if "data" not in data:
        raise ValueError("Invalid data structure: missing 'data' field")
    
    if "current" not in data["data"]:
        raise ValueError("Invalid data structure: missing 'current' field")
    
    print("AirVisual data validation successful")
    return data

def load_data_airvisual_to_postgresql(**context) -> None:
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    # Load mapping files
    with open("/opt/airflow/config/mapping_main_pollution.json", "r") as f:
        pollution_mapping = json.load(f)
    
    with open("/opt/airflow/config/mapping_weather_code.json", "r") as f:
        weather_mapping = json.load(f)
    
    # Load airvisual data
    with open("/opt/airflow/data/tmp_airvisual.json", "r") as f:
        airvisual_data = json.load(f)
    
    # Extract relevant data
    current_data = airvisual_data["data"]["current"]
    location_data = airvisual_data["data"]["location"]
    
    # Initialize PostgreSQL hook
    postgres_hook = PostgresHook(postgres_conn_id="postgres_conn")
    
    # Insert into dimLocationTable (check for duplicates)
    location_sql = """
        INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (latitude, longitude) DO NOTHING;
    """
    postgres_hook.run(
        location_sql,
        parameters=(
            location_data.get("city"),
            location_data.get("state"),
            location_data.get("country"),
            float(location_data.get("coordinates", {}).get("lat", 0)),
            float(location_data.get("coordinates", {}).get("lon", 0))
        )
    )
    
    # Insert into dimDateTimeTable
    timestamp = current_data.get("pollution", {}).get("ts")
    if timestamp:
        datetime_sql = """
            INSERT INTO dimDateTimeTable (timestamp, hour, day, month, year)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (timestamp) DO NOTHING;
        """
        dt = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        postgres_hook.run(
            datetime_sql,
            parameters=(
                timestamp,
                dt.hour,
                dt.day,
                dt.month,
                dt.year
            )
        )
    
    # Insert into dimMainPollutionTable
    pollution_data = current_data.get("pollution", {})
    main_pollutant = pollution_data.get("mainus")
    if main_pollutant:
        pollution_sql = """
            INSERT INTO dimMainPollutionTable (pollutant_code, pollutant_name, description)
            VALUES (%s, %s, %s)
            ON CONFLICT (pollutant_code) DO NOTHING;
        """
        pollutant_info = pollution_mapping.get(main_pollutant, {
            "name": main_pollutant,
            "description": "Unknown pollutant"
        })
        postgres_hook.run(
            pollution_sql,
            parameters=(
                main_pollutant,
                pollutant_info.get("name"),
                pollutant_info.get("description")
            )
        )
    
    # Insert into factAirVisualTable
    fact_sql = """
        INSERT INTO factAirVisualTable (
            timestamp, location_id, aqius, aqicn, mainus, maincn,
            p1, p2, o3, n2, so2, co, temperature, pressure, humidity,
            weather_code, wind_speed, wind_direction
        )
        VALUES (
            %s, 
            (SELECT location_id FROM dimLocationTable WHERE latitude = %s AND longitude = %s),
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        );
    """
    postgres_hook.run(
        fact_sql,
        parameters=(
            timestamp,
            float(location_data.get("coordinates", {}).get("lat", 0)),
            float(location_data.get("coordinates", {}).get("lon", 0)),
            pollution_data.get("aqius"),
            pollution_data.get("aqicn"),
            pollution_data.get("mainus"),
            pollution_data.get("maincn"),
            pollution_data.get("p1"),
            pollution_data.get("p2"),
            pollution_data.get("o3"),
            pollution_data.get("n2"),
            pollution_data.get("so2"),
            pollution_data.get("co"),
            current_data.get("weather", {}).get("tp"),
            current_data.get("weather", {}).get("pr"),
            current_data.get("weather", {}).get("hu"),
            current_data.get("weather", {}).get("ic"),
            current_data.get("weather", {}).get("ws"),
            current_data.get("weather", {}).get("wd")
        )
    )
    
    print("Data loaded successfully into PostgreSQL tables")

with DAG(
    dag_id="airvisual_pipeline_lat_long_v1",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["environmental_monitoring", "airvisual"],
    description="Fetch hourly air-quality data from AirVisual API and load into PostgreSQL",
) as dag:
    
    get_airvisual_data = PythonOperator(
        task_id="get_airvisual_data_hourly",
        python_callable=get_airvisual_data_hourly,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    read_airvisual_data = PythonOperator(
        task_id="read_data_airvisual",
        python_callable=read_data_airvisual,
    )
    
    load_to_postgres = PythonOperator(
        task_id="load_data_airvisual_to_postgresql",
        python_callable=load_data_airvisual_to_postgresql,
    )
    
    # Define task dependencies
    get_airvisual_data >> read_airvisual_data >> load_to_postgres