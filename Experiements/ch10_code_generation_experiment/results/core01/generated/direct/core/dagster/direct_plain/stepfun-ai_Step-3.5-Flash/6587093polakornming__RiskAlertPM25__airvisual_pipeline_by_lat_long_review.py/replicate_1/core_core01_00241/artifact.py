import json
import os
import configparser
import requests
from dagster import op, job, resource, RetryPolicy, In, Out, Nothing, Field, String, Float, Int, Dict
import psycopg2
from psycopg2 import sql
from typing import Any, Dict as TypingDict

# Resource for PostgreSQL connection
@resource(config_schema={"conn_str": Field(String)})
def postgres_resource(context):
    conn_str = context.resource_config["conn_str"]
    conn = psycopg2.connect(conn_str)
    try:
        yield conn
    finally:
        conn.close()

# Step 1: Fetch AirVisual API data and save to temporary JSON file
@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300),  # 5 minutes delay
    out=Out(str)
)
def get_airvisual_data_hourly(context) -> str:
    """Fetch hourly air-quality data from AirVisual API and persist as temporary JSON file."""
    # Read configuration
    config = configparser.ConfigParser()
    config.read("config/config.conf")
    
    # Extract API key (assuming section [airvisual] and key 'api_key')
    api_key = config.get("airvisual", "api_key", fallback=None)
    if not api_key:
        raise ValueError("API key not found in config/config.conf under [airvisual] section")
    
    # Fixed location parameters
    params = {
        "city": "Salaya",
        "state": "Nakhon Pathom",
        "country": "Thailand",
        "lat": 13.79059242,
        "lon": 100.32622308,
        "key": api_key
    }
    
    # Make HTTP request to AirVisual API
    url = "http://api.airvisual.com/v2/nearest_city"
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    
    data = response.json()
    
    # Persist to temporary file
    temp_file = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(temp_file), exist_ok=True)
    with open(temp_file, "w") as f:
        json.dump(data, f, indent=2)
    
    context.log.info(f"AirVisual data saved to {temp_file}")
    return temp_file

# Step 2: Read and validate the downloaded JSON data
@op(ins={"file_path": In(str)}, out=Out(TypingDict[str, Any]))
def read_data_airvisual(context, file_path: str) -> TypingDict[str, Any]:
    """Read and validate the downloaded JSON data structure."""
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Temporary file not found: {file_path}")
    
    with open(file_path, "r") as f:
        data = json.load(f)
    
    # Basic validation: check for expected top-level keys
    if "data" not in data:
        raise ValueError("Invalid JSON structure: missing 'data' key")
    
    validated_data = data["data"]
    context.log.info("JSON data validated successfully")
    return validated_data

# Step 3: Transform and load data into PostgreSQL
@op(
    ins={"validated_data": In(TypingDict[str, Any])},
    required_resource_keys={"postgres"},
    out=Out(Nothing)
)
def load_data_airvisual_to_postgresql(context, validated_data: TypingDict[str, Any]) -> None:
    """Transform validated air-quality data and load fact and dimension tables into PostgreSQL."""
    # Load mapping files
    mapping_main_pollution_path = "/opt/airflow/config/mapping_main_pollution.json"
    mapping_weather_code_path = "/opt/airflow/config/mapping_weather_code.json"
    
    with open(mapping_main_pollution_path, "r") as f:
        pollution_mapping = json.load(f)
    
    # Weather mapping is loaded but not used in this transformation (per pipeline description)
    with open(mapping_weather_code_path, "r") as f:
        weather_mapping = json.load(f)
    
    # Extract data from validated payload
    city = validated_data.get("city", "")
    state = validated_data.get("state", "")
    country = validated_data.get("country", "")
    coordinates = validated_data.get("coordinates", {})
    latitude = coordinates.get("latitude")
    longitude = coordinates.get("longitude")
    current = validated_data.get("current", {})
    pollution = current.get("pollution", {})
    weather = current.get("weather", {})
    
    aqius = pollution.get("aqius")
    main_pollution_code = pollution.get("mainus")
    datetime_str = weather.get("ts")  # Timestamp string from API
    
    if not all([city, state, country, latitude, longitude, aqius, main_pollution_code, datetime_str]):
        raise ValueError("Missing required fields in validated data")
    
    # Get pollution description from mapping
    main_pollution_desc = pollution_mapping.get(main_pollution_code, main_pollution_code)
    
    # Get PostgreSQL connection from resource
    postgres = context.resources.postgres
    conn = postgres
    cursor = conn.cursor()
    
    try:
        # Insert into dimDateTimeTable (assuming natural key is datetime string)
        cursor.execute(
            """
            INSERT INTO dimDateTimeTable (datetime) 
            VALUES (%s) 
            ON CONFLICT (datetime) DO NOTHING 
            RETURNING id
            """,
            (datetime_str,)
        )
        result = cursor.fetchone()
        if result:
            datetime_id = result[0]
        else:
            cursor.execute("SELECT id FROM dimDateTimeTable WHERE datetime = %s", (datetime_str,))
            datetime_id = cursor.fetchone()[0]
        
        # Insert into dimLocationTable (natural key: city, state, country)
        cursor.execute(
            """
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude) 
            VALUES (%s, %s, %s, %s, %s) 
            ON CONFLICT (city, state, country) DO NOTHING 
            RETURNING id
            """,
            (city, state, country, latitude, longitude)
        )
        result = cursor.fetchone()
        if result:
            location_id = result[0]
        else:
            cursor.execute(
                "SELECT id FROM dimLocationTable WHERE city = %s AND state = %s AND country = %s",
                (city, state, country)
            )
            location_id = cursor.fetchone()[0]
        
        # Insert into dimMainPollutionTable (natural key: code)
        cursor.execute(
            """
            INSERT INTO dimMainPollutionTable (code, description) 
            VALUES (%s, %s) 
            ON CONFLICT (code) DO NOTHING 
            RETURNING id
            """,
            (main_pollution_code, main_pollution_desc)
        )
        result = cursor.fetchone()
        if result:
            pollution_id = result[0]
        else:
            cursor.execute("SELECT id FROM dimMainPollutionTable WHERE code = %s", (main_pollution_code,))
            pollution_id = cursor.fetchone()[0]
        
        # Insert into factairvisualtable with duplicate check (natural key: datetime_id, location_id, main_pollution_id)
        cursor.execute(
            """
            INSERT INTO factairvisualtable (datetime_id, location_id, main_pollution_id, aqius) 
            VALUES (%s, %s, %s, %s) 
            ON CONFLICT (datetime_id, location_id, main_pollution_id) DO NOTHING
            """,
            (datetime_id, location_id, pollution_id, aqius)
        )
        
        conn.commit()
        context.log.info("Data loaded into PostgreSQL successfully")
        
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cursor.close()

# Define the job
@job(resource_defs={"postgres": postgres_resource})
def airvisual_pipeline_lat_long_v1():
    """AirVisual Lat/Long Review Pipeline."""
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated_data)

# Local execution entry point
if __name__ == "__main__":
    # Configure PostgreSQL resource (replace with actual connection string)
    postgres_config = {"conn_str": "postgresql://user:password@localhost:5432/airvisual_db"}
    
    result = airvisual_pipeline_lat_long_v1.execute_in_process(
        resource_defs={"postgres": postgres_resource.configured(postgres_config)}
    )
    assert result.success