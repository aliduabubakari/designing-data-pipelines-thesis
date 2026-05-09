import json
import os
from datetime import datetime, timedelta
from prefect import flow, task
import requests
import psycopg2
from psycopg2.extras import execute_values

# Fixed configuration paths and parameters
CONFIG_FILE = "config/config.conf"
TEMP_JSON_FILE = "/opt/airflow/data/tmp_airvisual.json"
MAPPING_POLLUTION_FILE = "/opt/airflow/config/mapping_main_pollution.json"
MAPPING_WEATHER_CODE_FILE = "/opt/airflow/config/mapping_weather_code.json"
CITY = "Salaya"
STATE = "Nakhon Pathom"
COUNTRY = "Thailand"
LATITUDE = 13.79059242
LONGITUDE = 100.32622308

@task(retries=2, retry_delay=timedelta(minutes=5))
def get_airvisual_data_hourly():
    """
    Fetch hourly air-quality data from AirVisual API and persist as temporary JSON file.
    Reads API key from config file and saves response to TEMP_JSON_FILE.
    """
    # Read API key from config
    with open(CONFIG_FILE, 'r') as f:
        config = json.load(f)
    api_key = config.get('api_key')
    if not api_key:
        raise ValueError("API key not found in config file")
    
    # Call AirVisual API
    base_url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        "city": CITY,
        "state": STATE,
        "country": COUNTRY,
        "lat": LATITUDE,
        "lon": LONGITUDE,
        "key": api_key
    }
    response = requests.get(base_url, params=params)
    response.raise_for_status()
    data = response.json()
    
    # Persist to temporary file
    os.makedirs(os.path.dirname(TEMP_JSON_FILE), exist_ok=True)
    with open(TEMP_JSON_FILE, 'w') as f:
        json.dump(data, f)
    
    return TEMP_JSON_FILE

@task
def read_data_airvisual(temp_file_path):
    """
    Read and validate the downloaded JSON data structure.
    Returns the parsed JSON data if valid.
    """
    with open(temp_file_path, 'r') as f:
        data = json.load(f)
    
    # Basic validation: check expected top-level structure
    if 'data' not in data:
        raise ValueError("Invalid JSON: missing 'data' key")
    if 'current' not in data['data']:
        raise ValueError("Invalid JSON: missing 'current' in data")
    if 'pollution' not in data['data']['current']:
        raise ValueError("Invalid JSON: missing 'pollution' in current data")
    
    return data

@task
def load_data_airvisual_to_postgresql(validated_data, mapping_pollution_file, mapping_weather_code_file):
    """
    Transform validated air-quality data and load fact/dimension tables into PostgreSQL.
    Implements duplicate checks using ON CONFLICT DO NOTHING.
    """
    # Load mapping files
    with open(mapping_pollution_file, 'r') as f:
        mapping_pollution = json.load(f)
    with open(mapping_weather_code_file, 'r') as f:
        mapping_weather_code = json.load(f)  # Not used in current logic but loaded per spec
    
    # Extract data components
    data = validated_data['data']
    time_str = data['time']
    dt = datetime.fromisoformat(time_str)
    city = data['city']
    state = data['state']
    country = data['country']
    lat = data['coordinates']['latitude']
    lon = data['coordinates']['longitude']
    pollution_data = data['current']['pollution']
    
    # Get PostgreSQL connection
    conn_string = os.getenv("POSTGRES_CONN")
    if not conn_string:
        raise ValueError("POSTGRES_CONN environment variable not set")
    
    with psycopg2.connect(conn_string) as conn:
        with conn.cursor() as cur:
            # Insert/get DateTime dimension
            cur.execute(
                """
                INSERT INTO dimDateTimeTable (datetime, hour, day, month, year)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (datetime) DO NOTHING RETURNING id
                """,
                (dt, dt.hour, dt.day, dt.month, dt.year)
            )
            result = cur.fetchone()
            if result:
                datetime_id = result[0]
            else:
                cur.execute("SELECT id FROM dimDateTimeTable WHERE datetime = %s", (dt,))
                datetime_id = cur.fetchone()[0]
            
            # Insert/get Location dimension
            cur.execute(
                """
                INSERT INTO dimLocationTable (city, state, country, latitude, longitude)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (city, state, country, latitude, longitude) DO NOTHING RETURNING id
                """,
                (city, state, country, lat, lon)
            )
            result = cur.fetchone()
            if result:
                location_id = result[0]
            else:
                cur.execute(
                    "SELECT id FROM dimLocationTable WHERE city = %s AND state = %s AND country = %s AND latitude = %s AND longitude = %s",
                    (city, state, country, lat, lon)
                )
                location_id = cur.fetchone()[0]
            
            # Process each pollution metric from mapping
            for pollution_key, pollution_name in mapping_pollution.items():
                if pollution_key in pollution_data:
                    value = pollution_data[pollution_key]
                    
                    # Insert/get MainPollution dimension
                    cur.execute(
                        """
                        INSERT INTO dimMainPollutionTable (pollution_name)
                        VALUES (%s)
                        ON CONFLICT (pollution_name) DO NOTHING RETURNING id
                        """,
                        (pollution_name,)
                    )
                    result = cur.fetchone()
                    if result:
                        pollution_id = result[0]
                    else:
                        cur.execute("SELECT id FROM dimMainPollutionTable WHERE pollution_name = %s", (pollution_name,))
                        pollution_id = cur.fetchone()[0]
                    
                    # Insert fact record with duplicate check
                    cur.execute(
                        """
                        INSERT INTO factairvisualtable (datetime_id, location_id, pollution_id, value)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (datetime_id, location_id, pollution_id) DO NOTHING
                        """,
                        (datetime_id, location_id, pollution_id, value)
                    )
        conn.commit()

@flow
def airvisual_pipeline_lat_long_v1():
    """
    AirVisual Lat/Long Review Pipeline
    Linear topology: fetch -> validate -> load
    Schedule: unknown (set during deployment if needed)
    """
    mapping_pollution_file = MAPPING_POLLUTION_FILE
    mapping_weather_code_file = MAPPING_WEATHER_CODE_FILE
    
    temp_file = get_airvisual_data_hourly()
    validated_data = read_data_airvisual(temp_file)
    load_data_airvisual_to_postgresql(validated_data, mapping_pollution_file, mapping_weather_code_file)

if __name__ == '__main__':
    airvisual_pipeline_lat_long_v1()