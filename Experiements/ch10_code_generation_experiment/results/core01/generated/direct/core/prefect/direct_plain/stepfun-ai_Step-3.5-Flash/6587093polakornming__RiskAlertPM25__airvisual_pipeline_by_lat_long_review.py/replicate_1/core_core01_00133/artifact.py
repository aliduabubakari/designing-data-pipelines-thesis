import json
import configparser
from datetime import datetime
from prefect import flow, task
from prefect import get_run_logger
import requests
import psycopg2
from psycopg2.extras import execute_values

@task(retries=2, retry_delay_seconds=300)
def get_airvisual_data_hourly():
    """
    Fetch hourly air-quality data from AirVisual API and persist as temporary JSON file.
    Uses config file for API key and writes response to /opt/airflow/data/tmp_airvisual.json.
    """
    logger = get_run_logger()
    config_path = "config/config.conf"
    output_path = "/opt/airflow/data/tmp_airvisual.json"
    
    # Fixed location parameters
    city = "Salaya"
    state = "Nakhon Pathom"
    country = "Thailand"
    latitude = 13.79059242
    longitude = 100.32622308
    
    try:
        # Read configuration
        config = configparser.ConfigParser()
        config.read(config_path)
        api_key = config["api"]["key"]
        
        # Build API request
        url = "http://api.airvisual.com/v2/nearest_city"
        params = {
            "city": city,
            "state": state,
            "country": country,
            "lat": latitude,
            "lon": longitude,
            "key": api_key
        }
        
        logger.info(f"Requesting AirVisual data for {city}, {state}, {country}")
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        
        # Persist to temporary file
        with open(output_path, "w") as f:
            json.dump(data, f, indent=2)
            
        logger.info(f"AirVisual data saved to {output_path}")
        return output_path
        
    except Exception as e:
        logger.error(f"Failed to fetch AirVisual data: {str(e)}")
        raise

@task
def read_data_airvisual(file_path: str):
    """
    Read and validate the downloaded JSON data structure.
    Returns validated data as Python dict for downstream processing.
    """
    logger = get_run_logger()
    
    try:
        with open(file_path, "r") as f:
            data = json.load(f)
            
        # Basic validation
        if data.get("status") != "success":
            raise ValueError(f"API returned non-success status: {data.get('status')}")
            
        if "data" not in data:
            raise ValueError("Missing 'data' key in response")
            
        # Validate expected nested structure
        data_obj = data["data"]
        required_keys = ["city", "state", "country", "coordinates", "current"]
        for key in required_keys:
            if key not in data_obj:
                raise ValueError(f"Missing required key '{key}' in data object")
                
        if "pollution" not in data_obj["current"]:
            raise ValueError("Missing 'pollution' in current data")
            
        logger.info("AirVisual data structure validated successfully")
        return data
        
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON in {file_path}: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Data validation failed: {str(e)}")
        raise

@task
def load_data_airvisual_to_postgresql(validated_data: dict):
    """
    Transform validated air-quality data and load fact and dimension tables into PostgreSQL.
    Uses mapping files for normalization and implements duplicate checking.
    """
    logger = get_run_logger()
    config_path = "config/config.conf"
    mapping_pollution_path = "/opt/airflow/config/mapping_main_pollution.json"
    mapping_weather_path = "/opt/airflow/config/mapping_weather_code.json"
    
    try:
        # Read database configuration
        config = configparser.ConfigParser()
        config.read(config_path)
        pg_config = {
            "host": config["postgres"]["host"],
            "port": config["postgres"]["port"],
            "dbname": config["postgres"]["dbname"],
            "user": config["postgres"]["user"],
            "password": config["postgres"]["password"]
        }
        
        # Read mapping files
        with open(mapping_pollution_path, "r") as f:
            pollution_mapping = json.load(f)
        with open(mapping_weather_path, "r") as f:
            weather_mapping = json.load(f)
            
        # Extract data from validated payload
        data_obj = validated_data["data"]
        current = data_obj["current"]
        pollution = current["pollution"]
        weather = current.get("weather", {})
        
        # Parse timestamp
        pollution_ts = datetime.fromisoformat(pollution["ts"].replace("Z", "+00:00"))
        
        # Prepare dimension records
        # DateTime dimension
        datetime_record = (
            pollution_ts,
            pollution_ts.year,
            pollution_ts.month,
            pollution_ts.day,
            pollution_ts.hour,
            pollution_ts.minute,
            pollution_ts.second
        )
        
        # Location dimension
        location_record = (
            data_obj["city"],
            data_obj["state"],
            data_obj["country"],
            data_obj["coordinates"]["latitude"],
            data_obj["coordinates"]["longitude"]
        )
        
        # Main pollution dimension (using US AQI main pollutant)
        main_pollutant = pollution["mainus"]
        if main_pollutant not in pollution_mapping:
            raise ValueError(f"Pollutant code '{main_pollutant}' not found in mapping")
        pollution_attrs = pollution_mapping[main_pollutant]
        pollution_record = (main_pollutant, pollution_attrs.get("name"), pollution_attrs.get("category"))
        
        # Weather dimension (if weather data exists)
        weather_record = None
        if weather:
            weather_code = weather.get("ic", "")
            if weather_code in weather_mapping:
                weather_attrs = weather_mapping[weather_code]
                weather_record = (
                    weather_code,
                    weather_attrs.get("description"),
                    weather.get("tp"),
                    weather.get("hu"),
                    weather.get("ws"),
                    weather.get("wd")
                )
        
        # Connect to PostgreSQL
        conn = psycopg2.connect(**pg_config)
        cur = conn.cursor()
        
        try:
            # 1. Load/Get dimDateTimeTable
            cur.execute("""
                INSERT INTO dimDateTimeTable (datetime, year, month, day, hour, minute, second)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (datetime) DO UPDATE SET datetime = EXCLUDED.datetime
                RETURNING datetime_id
            """, datetime_record)
            datetime_id = cur.fetchone()[0]
            
            # 2. Load/Get dimLocationTable
            cur.execute("""
                INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (city, state, country, latitude, longitude) 
                DO UPDATE SET city = EXCLUDED.city
                RETURNING location_id
            """, location_record)
            location_id = cur.fetchone()[0]
            
            # 3. Load/Get dimMainPollutionTable
            cur.execute("""
                INSERT INTO dimMainPollutionTable (code, name, category)
                VALUES (%s, %s, %s)
                ON CONFLICT (code) DO UPDATE SET code = EXCLUDED.code
                RETURNING main_pollution_id
            """, pollution_record)
            main_pollution_id = cur.fetchone()[0]
            
            # 4. Load dimWeatherTable if weather data exists
            weather_id = None
            if weather_record:
                cur.execute("""
                    INSERT INTO dimWeatherTable (code, description, temperature, humidity, wind_speed, wind_direction)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (code) DO UPDATE SET code = EXCLUDED.code
                    RETURNING weather_id
                """, weather_record)
                weather_id = cur.fetchone()[0]
            
            # 5. Load factairvisualtable with duplicate check
            # Check if record already exists for this datetime/location/pollution combination
            cur.execute("""
                SELECT fact_id FROM factairvisualtable 
                WHERE datetime_id = %s AND location_id = %s AND main_pollution_id = %s
            """, (datetime_id, location_id, main_pollution_id))
            
            existing = cur.fetchone()
            if not existing:
                cur.execute("""
                    INSERT INTO factairvisualtable 
                    (datetime_id, location_id, main_pollution_id, weather_id, aqius, aqicn, mainus, maincn)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    datetime_id,
                    location_id,
                    main_pollution_id,
                    weather_id,
                    pollution["aqius"],
                    pollution["aqicn"],
                    pollution["mainus"],
                    pollution["maincn"]
                ))
                logger.info("Inserted new fact record")
            else:
                logger.info(f"Fact record already exists (fact_id: {existing[0]}), skipping insert")
            
            conn.commit()
            logger.info("PostgreSQL load completed successfully")
            
        except psycopg2.Error as e:
            conn.rollback()
            logger.error(f"Database error: {str(e)}")
            raise
        finally:
            cur.close()
            conn.close()
            
    except Exception as e:
        logger.error(f"PostgreSQL load failed: {str(e)}")
        raise

@flow(name="airvisual_pipeline_lat_long_v1")
def airvisual_pipeline_lat_long_v1():
    """
    AirVisual Lat/Long Review Pipeline
    Fetches hourly air-quality data from AirVisual API, validates JSON payload,
    and loads transformed facts/dimensions into PostgreSQL.
    
    Topology: Linear (get -> read -> load)
    """
    # Step 1: Fetch data from API
    temp_file = get_airvisual_data_hourly()
    
    # Step 2: Read and validate data
    validated_data = read_data_airvisual(temp_file)
    
    # Step 3: Load to PostgreSQL
    load_data_airvisual_to_postgresql(validated_data)

if __name__ == "__main__":
    # Local execution
    airvisual_pipeline_lat_long_v1()
    # Note: For production scheduling, deploy with:
    # prefect deployment build flow.py:airvisual_pipeline_lat_long_v1 -n airvisual-deployment
    # Then apply schedule via Prefect UI or CLI if schedule becomes known