import json
import os
from pathlib import Path
from prefect import flow, task
from prefect_docker import DockerContainer


@task(retries=1)
def load_and_modify_stations():
    """Ingest and format station data from CSV into a structured JSON form."""
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python",
            "-c",
            """
import pandas as pd
import json

# Load stations data
df = pd.read_csv('/data/stations.csv')

# Format data
formatted_data = {
    'dataset_id': 2,
    'date_column': 'installation_date',
    'table_name': 'JOT_',
    'records': df.to_dict('records')
}

# Save to JSON
with open('/data/table_data_2.json', 'w') as f:
    json.dump(formatted_data, f)
"""
        ],
        volumes={
            str(Path.cwd() / "data"): "/data"
        }
    )
    container.run()
    return "table_data_2.json"


@task(retries=1)
def geocode_stations(input_file: str):
    """Geocode station locations using the HERE API."""
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python",
            "-c",
            """
import json
import requests

# Load input data
with open('/data/""" + input_file + """', 'r') as f:
    data = json.load(f)

# Geocode each station
for record in data['records']:
    if 'location' in record:
        # Mock geocoding - replace with actual HERE API call
        record['latitude'] = 40.7128
        record['longitude'] = -74.0060
        record['geocoded'] = True

# Save geocoded data
with open('/data/reconciled_table_2.json', 'w') as f:
    json.dump(data, f)
"""
        ],
        volumes={
            str(Path.cwd() / "data"): "/data"
        }
    )
    container.run()
    return "reconciled_table_2.json"


@task(retries=1)
def fetch_historical_weather(input_file: str):
    """Fetch historical weather data for the station locations."""
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python",
            "-c",
            """
import json
import requests

# Load input data
with open('/data/""" + input_file + """', 'r') as f:
    data = json.load(f)

# Fetch weather data for each station
for record in data['records']:
    if 'latitude' in record and 'longitude' in record:
        # Mock weather data - replace with actual OpenMeteo API call
        record['weather'] = {
            'temperature': 22.5,
            'humidity': 65,
            'precipitation': 12.3
        }

# Save weather-enriched data
with open('/data/open_meteo_2.json', 'w') as f:
    json.dump(data, f)
"""
        ],
        volumes={
            str(Path.cwd() / "data"): "/data"
        }
    )
    container.run()
    return "open_meteo_2.json"


@task(retries=1)
def classify_land_use(input_file: str):
    """Classify the surrounding land use for each station."""
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python",
            "-c",
            """
import json

# Load input data
with open('/data/""" + input_file + """', 'r') as f:
    data = json.load(f)

# Classify land use for each station
for record in data['records']:
    if 'latitude' in record and 'longitude' in record:
        # Mock land use classification - replace with actual Geoapify API call
        record['land_use'] = {
            'type': 'urban',
            'density': 'high',
            'vegetation': 0.15
        }

# Save land-use classified data
with open('/data/land_use_2.json', 'w') as f:
    json.dump(data, f)
"""
        ],
        volumes={
            str(Path.cwd() / "data"): "/data"
        }
    )
    container.run()
    return "land_use_2.json"


@task(retries=1)
def fetch_population_density(input_file: str):
    """Add population-density context for each station."""
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python",
            "-c",
            """
import json

# Load input data
with open('/data/""" + input_file + """', 'r') as f:
    data = json.load(f)

# Fetch population density for each station
for record in data['records']:
    if 'latitude' in record and 'longitude' in record:
        # Mock population density - replace with actual WorldPop API call
        record['population_density'] = {
            'value': 1500,
            'unit': 'people_per_km2'
        }

# Save population-density enriched data
with open('/data/pop_density_2.json', 'w') as f:
    json.dump(data, f)
"""
        ],
        volumes={
            str(Path.cwd() / "data"): "/data"
        }
    )
    container.run()
    return "pop_density_2.json"


@task(retries=1)
def calculate_risk_score(input_file: str):
    """Compute a composite environmental risk score."""
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python",
            "-c",
            """
import json

# Load input data
with open('/data/""" + input_file + """', 'r') as f:
    data = json.load(f)

# Calculate risk score for each station
for record in data['records']:
    # Simple risk scoring formula - replace with actual formula
    weather_factor = record.get('weather', {}).get('precipitation', 0) / 100
    land_use_factor = 0.3 if record.get('land_use', {}).get('type') == 'urban' else 0.1
    pop_factor = min(record.get('population_density', {}).get('value', 0) / 5000, 1.0)
    
    risk_score = (weather_factor + land_use_factor + pop_factor) / 3
    record['risk_score'] = round(risk_score, 3)

# Save risk-scored data
with open('/data/column_extended_2.json', 'w') as f:
    json.dump(data, f)
"""
        ],
        volumes={
            str(Path.cwd() / "data"): "/data"
        }
    )
    container.run()
    return "column_extended_2.json"


@task(retries=1)
def save_environmental_dataset(input_file: str):
    """Materialize the final enriched environmental dataset."""
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python",
            "-c",
            """
import json
import pandas as pd

# Load input data
with open('/data/""" + input_file + """', 'r') as f:
    data = json.load(f)

# Convert to DataFrame and save as CSV
df = pd.DataFrame(data['records'])
df.to_csv('/data/enriched_data_2.csv', index=False)
"""
        ],
        volumes={
            str(Path.cwd() / "data"): "/data"
        }
    )
    container.run()
    return "enriched_data_2.csv"


@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline():
    """Enrich station data with geocoding, weather, land-use, and demographic context."""
    # Create data directory if it doesn't exist
    os.makedirs("data", exist_ok=True)
    
    # Linear pipeline execution
    table_data = load_and_modify_stations()
    reconciled_data = geocode_stations(table_data)
    weather_data = fetch_historical_weather(reconciled_data)
    land_use_data = classify_land_use(weather_data)
    pop_density_data = fetch_population_density(land_use_data)
    risk_scored_data = calculate_risk_score(pop_density_data)
    final_dataset = save_environmental_dataset(risk_scored_data)
    
    return final_dataset


if __name__ == "__main__":
    # For deployment scheduling, configure via Prefect UI/CLI
    environmental_monitoring_pipeline()