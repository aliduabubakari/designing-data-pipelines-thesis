from prefect import flow, task
import requests
import json
import os
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime
import configparser


@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly():
    """
    Fetch hourly air-quality data from AirVisual API and persist as temporary JSON file.
    """
    # Fixed location parameters
    CITY = "Salaya"
    STATE = "Nakhon Pathom"
    COUNTRY = "Thailand"
    LATITUDE = 13.79059242
    LONGITUDE = 100.32622308
    
    # Read configuration
    config_path = "config/config.conf"
    config = configparser.ConfigParser()
    config.read(config_path)
    api_key = config.get("airvisual", "api_key", fallback=None)
    
    if not api_key:
        raise ValueError("API key not found in config file")
    
    # Construct API request
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "key": api_key,
        "city": CITY,
        "state": STATE,
        "country": COUNTRY,
        "lat": LATITUDE,
        "lon": LONGITUDE
    }
    
    # Make HTTP request
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()
    
    # Write to temporary file
    temp_file = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(temp_file), exist_ok=True)
    with open(temp_file, "w") as f:
        json.dump(data, f, indent=2)
    
    return temp_file


@task
def read_data_airvisual(temp_file_path):
    """
    Read and validate the downloaded JSON data structure.
    """
    with open(temp_file_path, "r") as f:
        data = json.load(f)
    
    # Validate expected structure
    if "data" not in data:
        raise ValueError("Missing 'data' key in API response")
    if not isinstance(data["data"], list) or len(data["data"]) == 0:
        raise ValueError("'data' should be a non-empty list")
    
    # Validate first city entry has required fields
    city_data = data["data"][0]
    required_fields = ["city", "state", "country", "location", "current"]
    for field in required_fields:
        if field not in city_data:
            raise ValueError(f"Missing required field '{field}' in city data")
    
    if "pollution" not in city_data["current"] or "weather" not in city_data["current"]:
        raise ValueError("Missing 'pollution' or 'weather' in current data")
    
    return data


@task
def load_data_airvisual_to_postgresql(validated_data, temp_file_path):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    """
    # Read mapping files
    mapping_pollution_path = "/opt/airflow/config/mapping_main_pollution.json"
    mapping_weather_path = "/opt/airflow/config/mapping_weather_code.json"
    
    with open(mapping_pollution_path, "r") as f:
        pollution_mapping = json.load(f)
    
    with open(mapping_weather_path, "r") as f:
        weather_mapping = json.load(f)
    
    # Read config for database connection
    config_path = "config/config.conf"
    config = configparser.ConfigParser()
    config.read(config_path)
    db_conn_str = config.get("postgres", "connection_string", fallback=None)
    
    if not db_conn_str:
        raise ValueError("Database connection string not found in config file")
    
    # Extract city data (first entry)
    city_data = validated_data["data"][0]
    current = city_data["current"]
    pollution = current["pollution"]
    weather = current["weather"]
    
    # Parse timestamps
    pollution_ts = datetime.fromisoformat(pollution["ts"].replace("Z", "+00:00"))
    weather_ts = datetime.fromisoformat(weather["ts"].replace("Z", "+00:00"))
    # Use pollution timestamp as primary datetime
    dt_ts = pollution_ts
    
    # Extract coordinates
    coordinates = city_data["location"]["coordinates"]
    longitude = coordinates[0]
    latitude = coordinates[1]
    
    # Map pollution code to ID
    main_pollution_code = pollution.get("mainus") or pollution.get("maincn", "unknown")
    pollution_id = pollution_mapping.get(main_pollution_code, 0)
    
    # Connect to database
    conn = psycopg2.connect(db_conn_str)
    cursor = conn.cursor()
    
    try:
        # 1. Load/insert dimDateTimeTable
        cursor.execute("""
            INSERT INTO dimDateTimeTable (datetime, year, month, day, hour, minute, second)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime) DO UPDATE
            SET year = EXCLUDED.year
            RETURNING datetime_id
        """, (dt_ts, dt_ts.year, dt_ts.month, dt_ts.day, 
              dt_ts.hour, dt_ts.minute, dt_ts.second))
        datetime_id = cursor.fetchone()[0]
        
        # 2. Load/insert dimLocationTable
        cursor.execute("""
            INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (city, state, country) DO UPDATE
            SET latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude
            RETURNING location_id
        """, (city_data["city"], city_data["state"], 
              city_data["country"], latitude, longitude))
        location_id = cursor.fetchone()[0]
        
        # 3. Load/insert dimMainPollutionTable
        cursor.execute("""
            INSERT INTO dimMainPollutionTable (pollution_code, pollution_name)
            VALUES (%s, %s)
            ON CONFLICT (pollution_code) DO NOTHING
            RETURNING pollution_id
        """, (main_pollution_code, pollution_mapping.get(main_pollution_code, "Unknown")))
        result = cursor.fetchone()
        pollution_id = result[0] if result else pollution_id
        
        # 4. Insert into factairvisualtable with duplicate check
        cursor.execute("""
            INSERT INTO factairvisualtable (
                datetime_id, location_id, pollution_id,
                aqius, aqicn, tp, hu, ws, wd, ic
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (datetime_id, location_id, pollution_id) DO NOTHING
        """, (
            datetime_id, location_id, pollution_id,
            pollution.get("aqius"), pollution.get("aqicn"),
            weather.get("tp"), weather.get("hu"),
            weather.get("ws"), weather.get("wd"),
            weather.get("ic")
        ))
        
        conn.commit()
        
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cursor.close()
        conn.close()
    
    return {
        "datetime_id": datetime_id,
        "location_id": location_id,
        "pollution_id": pollution_id,
        "rows_inserted": cursor.rowcount
    }


@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """
    AirVisual Lat/Long Review Pipeline:
    Fetch hourly air-quality data from AirVisual API, validate JSON payload,
    and load transformed facts and dimensions into PostgreSQL.
    """
    # Linear execution flow
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_result = load_data_airvisual_to_postgresql(validated_data, temp_file)
    return load_result


if __name__ == "__main__":
    # Local execution
    result = airvisual_pipeline_lat_long_v1()
    print(f"Pipeline completed. Result: {result}")
    
    # Note: For production deployment, schedule would be configured in Prefect UI/API
    # Example schedule comment: 
    # - Could be deployed with schedule: "0 * * * *" (hourly) if needed