from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

import requests
from airflow.decorators import task
from airflow.models.dag import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="airvisual_pipeline_lat_long_v1",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["environmental_monitoring", "airvisual"],
    description="Fetch hourly air-quality data from AirVisual API and load to PostgreSQL",
) as dag:
    
    @task(task_id="get_airvisual_data_hourly")
    def get_airvisual_data_hourly():
        """Fetch hourly air-quality data from AirVisual API and persist as temporary JSON file."""
        import configparser
        
        # Read configuration
        config = configparser.ConfigParser()
        config_path = os.path.join(os.path.dirname(__file__), "..", "config", "config.conf")
        config.read(config_path)
        
        api_key = config.get("api", "airvisual_api_key", fallback="")
        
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
        
        # Save to temporary file
        output_dir = "/opt/airflow/data"
        os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, "tmp_airvisual.json")
        
        with open(output_path, "w") as f:
            json.dump(response.json(), f, indent=2)
        
        return output_path
    
    @task(task_id="read_data_airvisual")
    def read_data_airvisual(file_path: str):
        """Read and validate the downloaded JSON data structure."""
        with open(file_path, "r") as f:
            data = json.load(f)
        
        # Basic validation
        if "data" not in data:
            raise ValueError("Invalid JSON structure: missing 'data' field")
        
        if "current" not in data["data"]:
            raise ValueError("Invalid JSON structure: missing 'current' field")
        
        required_fields = ["pollution", "weather", "location"]
        for field in required_fields:
            if field not in data["data"]["current"]:
                raise ValueError(f"Invalid JSON structure: missing '{field}' in current data")
        
        return data
    
    @task(task_id="load_data_airvisual_to_postgresql")
    def load_data_airvisual_to_postgresql(data: dict):
        """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
        import configparser
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        # Read mapping configurations
        pollution_mapping_path = "/opt/airflow/config/mapping_main_pollution.json"
        weather_mapping_path = "/opt/airflow/config/mapping_weather_code.json"
        
        with open(pollution_mapping_path, "r") as f:
            pollution_mapping = json.load(f)
        
        with open(weather_mapping_path, "r") as f:
            weather_mapping = json.load(f)
        
        # Extract data
        current = data["data"]["current"]
        pollution = current["pollution"]
        weather = current["weather"]
        location = data["data"]["location"]
        
        # Connect to PostgreSQL
        pg_hook = PostgresHook(postgres_conn_id="postgres_conn")
        
        # Load dimension tables
        # DateTime dimension
        timestamp = datetime.fromisoformat(pollution["ts"].replace("Z", "+00:00"))
        pg_hook.run(
            """
            INSERT INTO dimDateTimeTable (datetime_key, date, time, hour, day_of_week, month, year)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime_key) DO NOTHING
            """,
            parameters=(
                timestamp.strftime("%Y%m%d%H"),
                timestamp.date(),
                timestamp.time(),
                timestamp.hour,
                timestamp.weekday(),
                timestamp.month,
                timestamp.year,
            ),
        )
        
        # Location dimension
        pg_hook.run(
            """
            INSERT INTO dimLocationTable (location_key, city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_key) DO NOTHING
            """,
            parameters=(
                f"{location['coordinates'][1]}_{location['coordinates'][0]}",
                location.get("city", "Unknown"),
                location.get("state", "Unknown"),
                location.get("country", "Unknown"),
                location["coordinates"][1],
                location["coordinates"][0],
            ),
        )
        
        # Main Pollution dimension
        aqi_us = pollution.get("aqius", 0)
        main_pollution = pollution.get("mainus", "unknown")
        pollution_desc = pollution_mapping.get(main_pollution, main_pollution)
        
        pg_hook.run(
            """
            INSERT INTO dimMainPollutionTable (pollution_key, pollution_code, pollution_name, aqi_value)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (pollution_key) DO NOTHING
            """,
            parameters=(main_pollution, main_pollution, pollution_desc, aqi_us),
        )
        
        # Fact table
        datetime_key = timestamp.strftime("%Y%m%d%H")
        location_key = f"{location['coordinates'][1]}_{location['coordinates'][0]}"
        
        pg_hook.run(
            """
            INSERT INTO factairvisualtable (
                datetime_key, location_key, pollution_key,
                aqi_us, aqi_cn, pm25, pm10, o3, no2, so2, co,
                temperature, pressure, humidity, wind_speed, wind_direction,
                weather_code, weather_description
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime_key, location_key) DO NOTHING
            """,
            parameters=(
                datetime_key,
                location_key,
                main_pollution,
                aqi_us,
                pollution.get("aqicn", 0),
                pollution.get("p2", {}).get("v", 0),
                pollution.get("p1", {}).get("v", 0),
                pollution.get("o3", {}).get("v", 0),
                pollution.get("n2", {}).get("v", 0),
                pollution.get("s2", {}).get("v", 0),
                pollution.get("co", {}).get("v", 0),
                weather.get("tp", 0),
                weather.get("pr", 0),
                weather.get("hu", 0),
                weather.get("ws", 0),
                weather.get("wd", 0),
                weather.get("ic", "unknown"),
                weather_mapping.get(weather.get("ic", "unknown"), "unknown"),
            ),
        )
    
    # Create dimension tables if they don't exist
    create_dim_datetime = PostgresOperator(
        task_id="create_dim_datetime_table",
        postgres_conn_id="postgres_conn",
        sql="""
            CREATE TABLE IF NOT EXISTS dimDateTimeTable (
                datetime_key VARCHAR(20) PRIMARY KEY,
                date DATE NOT NULL,
                time TIME NOT NULL,
                hour INTEGER NOT NULL,
                day_of_week INTEGER NOT NULL,
                month INTEGER NOT NULL,
                year INTEGER NOT NULL
            );
        """,
    )
    
    create_dim_location = PostgresOperator(
        task_id="create_dim_location_table",
        postgres_conn_id="postgres_conn",
        sql="""
            CREATE TABLE IF NOT EXISTS dimLocationTable (
                location_key VARCHAR(50) PRIMARY KEY,
                city VARCHAR(100),
                state VARCHAR(100),
                country VARCHAR(100),
                latitude DECIMAL(10, 8),
                longitude DECIMAL(11, 8)
            );
        """,
    )
    
    create_dim_pollution = PostgresOperator(
        task_id="create_dim_pollution_table",
        postgres_conn_id="postgres_conn",
        sql="""
            CREATE TABLE IF NOT EXISTS dimMainPollutionTable (
                pollution_key VARCHAR(50) PRIMARY KEY,
                pollution_code VARCHAR(50),
                pollution_name VARCHAR(100),
                aqi_value INTEGER
            );
        """,
    )
    
    create_fact_table = PostgresOperator(
        task_id="create_fact_airvisual_table",
        postgres_conn_id="postgres_conn",
        sql="""
            CREATE TABLE IF NOT EXISTS factairvisualtable (
                datetime_key VARCHAR(20),
                location_key VARCHAR(50),
                pollution_key VARCHAR(50),
                aqi_us INTEGER,
                aqi_cn INTEGER,
                pm25 DECIMAL(10, 2),
                pm10 DECIMAL(10, 2),
                o3 DECIMAL(10, 2),
                no2 DECIMAL(10, 2),
                so2 DECIMAL(10, 2),
                co DECIMAL(10, 2),
                temperature DECIMAL(5, 2),
                pressure DECIMAL(7, 2),
                humidity INTEGER,
                wind_speed DECIMAL(5, 2),
                wind_direction INTEGER,
                weather_code VARCHAR(10),
                weather_description VARCHAR(100),
                PRIMARY KEY (datetime_key, location_key),
                FOREIGN KEY (datetime_key) REFERENCES dimDateTimeTable(datetime_key),
                FOREIGN KEY (location_key) REFERENCES dimLocationTable(location_key),
                FOREIGN KEY (pollution_key) REFERENCES dimMainPollutionTable(pollution_key)
            );
        """,
    )
    
    # Define task dependencies
    get_data = get_airvisual_data_hourly()
    read_data = read_data_airvisual(get_data)
    load_data = load_data_airvisual_to_postgresql(read_data)
    
    # Table creation tasks
    [create_dim_datetime, create_dim_location, create_dim_pollution, create_fact_table] >> get_data
    get_data >> read_data >> load_data