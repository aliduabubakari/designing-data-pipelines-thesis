import json
import os
import requests
from dagster import op, job, RetryPolicy
from sqlalchemy import create_engine, text

@op(
    retry_policy=RetryPolicy(max_retries=2, delay=300)  # 5 minutes in seconds
)
def get_airvisual_data_hourly():
    """Fetch hourly air-quality data from AirVisual API and save as JSON."""
    config_path = "config/config.conf"
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Config file not found: {config_path}")
    
    # Minimal config parsing stub - assuming API key is in config
    with open(config_path, 'r') as f:
        config = json.load(f)
    
    api_key = config.get('api_key', 'demo_key')  # Default for safety
    url = "http://api.airvisual.com/v2/nearest_city"
    params = {
        'lat': 13.79059242,
        'lon': 100.32622308,
        'key': api_key
    }
    
    response = requests.get(url, params=params)
    response.raise_for_status()
    
    output_path = "/opt/airflow/data/tmp_airvisual.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    return output_path

@op
def read_data_airvisual(get_airvisual_data_hourly):
    """Read and validate the downloaded JSON data structure."""
    with open(get_airvisual_data_hourly, 'r') as f:
        data = json.load(f)
    
    # Basic validation
    required_keys = ['status', 'data']
    if not all(key in data for key in required_keys):
        raise ValueError("Invalid API response structure")
    
    if data['status'] != 'success':
        raise ValueError(f"API returned error status: {data['status']}")
    
    return data

@op
def load_data_airvisual_to_postgresql(read_data_airvisual):
    """Transform validated data and load into PostgreSQL tables."""
    data = read_data_airvisual
    
    # Load mapping files
    pollution_map_path = "/opt/airflow/config/mapping_main_pollution.json"
    weather_map_path = "/opt/airflow/config/mapping_weather_code.json"
    
    with open(pollution_map_path, 'r') as f:
        pollution_map = json.load(f)
    
    with open(weather_map_path, 'r') as f:
        weather_map = json.load(f)
    
    # Database connection stub - credentials should be configured externally
    engine = create_engine('postgresql://user:pass@localhost:5432/airquality')
    
    # Transform and load data (simplified)
    with engine.connect() as conn:
        # Example transformation and insert - actual logic would be more complex
        current_data = data['data']
        
        # Load fact table
        fact_insert = text("""
            INSERT INTO factairvisualtable (timestamp, location_id, pollution_id, temperature, humidity, pressure)
            VALUES (:timestamp, :location_id, :pollution_id, :temp, :humidity, :pressure)
            ON CONFLICT DO NOTHING
        """)
        
        conn.execute(fact_insert, {
            'timestamp': current_data['current']['weather']['ts'],
            'location_id': 1,  # Would be derived from location data
            'pollution_id': pollution_map.get(str(current_data['current']['pollution']['aqius']), 0),
            'temp': current_data['current']['weather']['tp'],
            'humidity': current_data['current']['weather']['hu'],
            'pressure': current_data['current']['weather']['pr']
        })
        
        # Similar inserts for dimension tables would follow
        # dimDateTimeTable, dimLocationTable, dimMainPollutionTable
    
    return "Data loaded successfully"

@job
def airvisual_pipeline_lat_long_v1():
    load_data_airvisual_to_postgresql(read_data_airvisual(get_airvisual_data_hourly()))

if __name__ == '__main__':
    airvisual_pipeline_lat_long_v1.execute_in_process()