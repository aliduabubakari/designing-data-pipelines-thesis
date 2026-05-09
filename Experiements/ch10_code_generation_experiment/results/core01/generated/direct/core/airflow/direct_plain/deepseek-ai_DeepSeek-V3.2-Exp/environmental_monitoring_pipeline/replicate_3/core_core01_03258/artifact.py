import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='environmental_monitoring_network_v1',
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['environmental_monitoring', 'batch', 'enrichment'],
) as dag:

    # Define file paths
    input_file = 'stations.csv'
    table_data_file = 'table_data_2.json'
    reconciled_table_file = 'reconciled_table_2.json'
    open_meteo_file = 'open_meteo_2.json'
    land_use_file = 'land_use_2.json'
    pop_density_file = 'pop_density_2.json'
    column_extended_file = 'column_extended_2.json'
    enriched_data_file = 'enriched_data_2.csv'

    # Wait for input file
    wait_for_input = FileSensor(
        task_id='wait_for_input_file',
        filepath=input_file,
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Step 1: Load and modify stations
    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='python:3.9-slim',
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
import pandas as pd
import json
import sys

# Read input CSV
df = pd.read_csv('stations.csv')

# Process data (example transformation)
df['processed'] = True

# Save to JSON
output_data = df.to_dict(orient='records')
with open('table_data_2.json', 'w') as f:
    json.dump(output_data, f)

print("Successfully created table_data_2.json")
            '''
        ],
        volumes=[
            f'{os.getcwd()}:/opt/airflow',
        ],
        working_dir='/opt/airflow',
        network_mode='bridge',
        environment={
            'DATASET_ID': '2',
            'DATE_COLUMN': 'installation_date',
            'TABLE_NAME': 'JOT_',
        },
    )

    # Step 2: Geocode stations
    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='python:3.9-slim',
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
import json
import sys

# Load input data
with open('table_data_2.json', 'r') as f:
    data = json.load(f)

# Simulate geocoding (replace with actual HERE API integration)
for record in data:
    if 'location' in record:
        record['latitude'] = 40.7128
        record['longitude'] = -74.0060
        record['geocoded'] = True

# Save geocoded data
with open('reconciled_table_2.json', 'w') as f:
    json.dump(data, f)

print("Successfully created reconciled_table_2.json")
            '''
        ],
        volumes=[
            f'{os.getcwd()}:/opt/airflow',
        ],
        working_dir='/opt/airflow',
        network_mode='bridge',
        environment={
            'COLUMN_NAME': 'location',
            'RECONCILIATOR_ID': 'geocodingHere',
            'DATASET_ID': '2',
        },
    )

    # Step 3: Fetch historical weather
    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='python:3.9-slim',
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
import json
import sys

# Load geocoded data
with open('reconciled_table_2.json', 'r') as f:
    data = json.load(f)

# Simulate weather data fetch (replace with actual OpenMeteo API integration)
for record in data:
    if 'latitude' in record and 'longitude' in record:
        record['temperature'] = 20.5
        record['humidity'] = 65.0
        record['precipitation'] = 0.0

# Save weather-enriched data
with open('open_meteo_2.json', 'w') as f:
    json.dump(data, f)

print("Successfully created open_meteo_2.json")
            '''
        ],
        volumes=[
            f'{os.getcwd()}:/opt/airflow',
        ],
        working_dir='/opt/airflow',
        network_mode='bridge',
    )

    # Step 4: Classify land use
    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='python:3.9-slim',
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
import json
import sys

# Load weather-enriched data
with open('open_meteo_2.json', 'r') as f:
    data = json.load(f)

# Simulate land use classification (replace with actual Geoapify API integration)
for record in data:
    record['land_use_type'] = 'urban'
    record['land_use_score'] = 0.7

# Save land-use classified data
with open('land_use_2.json', 'w') as f:
    json.dump(data, f)

print("Successfully created land_use_2.json")
            '''
        ],
        volumes=[
            f'{os.getcwd()}:/opt/airflow',
        ],
        working_dir='/opt/airflow',
        network_mode='bridge',
    )

    # Step 5: Fetch population density
    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='python:3.9-slim',
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
import json
import sys

# Load land-use classified data
with open('land_use_2.json', 'r') as f:
    data = json.load(f)

# Simulate population density fetch (replace with actual WorldPop API integration)
for record in data:
    record['population_density'] = 2500.0
    record['population_score'] = 0.6

# Save population-density enriched data
with open('pop_density_2.json', 'w') as f:
    json.dump(data, f)

print("Successfully created pop_density_2.json")
            '''
        ],
        volumes=[
            f'{os.getcwd()}:/opt/airflow',
        ],
        working_dir='/opt/airflow',
        network_mode='bridge',
    )

    # Step 6: Calculate risk score
    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='python:3.9-slim',
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
import json
import sys

# Load population-density enriched data
with open('pop_density_2.json', 'r') as f:
    data = json.load(f)

# Calculate composite environmental risk score
for record in data:
    # Example scoring formula (adjust based on actual requirements)
    temp_score = record.get('temperature', 0) / 50.0 if record.get('temperature') else 0
    humidity_score = record.get('humidity', 0) / 100.0 if record.get('humidity') else 0
    land_use_score = record.get('land_use_score', 0)
    pop_score = record.get('population_score', 0)
    
    # Composite score (weighted average)
    record['risk_score'] = (temp_score * 0.25 + 
                           humidity_score * 0.25 + 
                           land_use_score * 0.25 + 
                           pop_score * 0.25)
    record['risk_category'] = 'high' if record['risk_score'] > 0.7 else 'medium' if record['risk_score'] > 0.4 else 'low'

# Save risk-scored data
with open('column_extended_2.json', 'w') as f:
    json.dump(data, f)

print("Successfully created column_extended_2.json")
            '''
        ],
        volumes=[
            f'{os.getcwd()}:/opt/airflow',
        ],
        working_dir='/opt/airflow',
        network_mode='bridge',
    )

    # Step 7: Save environmental dataset
    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='python:3.9-slim',
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
import json
import pandas as pd
import sys

# Load risk-scored data
with open('column_extended_2.json', 'r') as f:
    data = json.load(f)

# Convert to DataFrame
df = pd.DataFrame(data)

# Save to CSV
df.to_csv('enriched_data_2.csv', index=False)

print("Successfully created enriched_data_2.csv")
print(f"Dataset saved with {len(df)} records")
            '''
        ],
        volumes=[
            f'{os.getcwd()}:/opt/airflow',
        ],
        working_dir='/opt/airflow',
        network_mode='bridge',
    )

    # Define task dependencies
    wait_for_input >> load_and_modify_stations
    load_and_modify_stations >> geocode_stations
    geocode_stations >> fetch_historical_weather
    fetch_historical_weather >> classify_land_use
    classify_land_use >> fetch_population_density
    fetch_population_density >> calculate_risk_score
    calculate_risk_score >> save_environmental_dataset