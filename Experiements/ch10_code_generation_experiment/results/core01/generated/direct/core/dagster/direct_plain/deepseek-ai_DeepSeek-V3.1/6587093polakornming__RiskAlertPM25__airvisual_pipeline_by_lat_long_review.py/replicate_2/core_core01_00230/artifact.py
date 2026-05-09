import json
import os
import requests
from dagster import op, job, RetryPolicy
from sqlalchemy import create_engine, text

@op(retry_policy=RetryPolicy(max_retries=2, delay=300))
def get_airvisual_data_hourly():
    """Fetch hourly air-quality data from AirVisual API and save as JSON."""
    config_path = "config/config.conf"
    with open(config_path, 'r') as f:
        config = json.load(f)
    
    api_key = config.get('api_key', 'demo_key')
    params = {
        'city': 'Salaya',
        'state': 'Nakhon Pathom',
        'country': 'Thailand',
        'lat': 13.79059242,
        'lon': 100.32622308,
        'key': api_key
    }
    url = "http://api.airvisual.com/v2/nearest_city"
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
    
    required_keys = ['status', 'data']
    if not all(key in data for key in required_keys):
        raise ValueError("Invalid JSON structure: missing required keys")
    
    return data

@op
def load_data_airvisual_to_postgresql(read_data_airvisual):
    """Transform validated data and load into PostgreSQL tables."""
    data = read_data_airvisual
    
    # Load mapping files
    with open('/opt/airflow/config/mapping_main_pollution.json', 'r') as f:
        pollution_map = json.load(f)
    with open('/opt/airflow/config/mapping_weather_code.json', 'r') as f:
        weather_map = json.load(f)
    
    # Database connection (placeholder - should use Dagster resources)
    engine = create_engine('postgresql://user:pass@localhost:5432/db')
    
    # Transform and load data (simplified)
    with engine.connect() as conn:
        # Load fact table
        fact_data = {
            'timestamp': data['data']['current']['pollution']['ts'],
            'location_id': 1,  # Would normally derive from dimLocationTable
            'pollution_id': 1, # Would normally derive from dimMainPollutionTable
            'aqius': data['data']['current']['pollution']['aqius']
        }
        conn.execute(
            text("INSERT INTO factairvisualtable (timestamp, location_id, pollution_id, aqius) VALUES (:timestamp, :location_id, :pollution_id, :aqius)"),
            fact_data
        )
        
        # Load dimension tables (simplified)
        # dimDateTimeTable, dimLocationTable, dimMainPollutionTable would be populated similarly
        
    return "Data loaded successfully"

@job
def airvisual_pipeline_lat_long_v1():
    load_data_airvisual_to_postgresql(read_data_airvisual(get_airvisual_data_hourly()))

if __name__ == '__main__':
    airvisual_pipeline_lat_long_v1.execute_in_process()