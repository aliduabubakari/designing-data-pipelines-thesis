import asyncio
import subprocess
import json
import csv
from typing import Dict, Any, List
from pathlib import Path

from prefect import flow, task
from prefect_docker import DockerContainer
from prefect.blocks.system import Secret


@task(retries=1)
def load_and_modify_stations(
    input_file: str = "stations.csv",
    output_file: str = "table_data_2.json",
    dataset_id: int = 2,
    date_column: str = "installation_date",
    table_name: str = "JOT_"
) -> str:
    """
    Ingest and format station data from CSV into structured JSON.
    Uses container_run mechanism.
    """
    # Using prefect-docker for container execution
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python", "-c",
            f"""
import json
import csv
import sys
import os

input_path = '/data/{input_file}'
output_path = '/data/{output_file}'

if not os.path.exists(input_path):
    print(f"Input file {{input_path}} not found")
    sys.exit(1)

data = []
with open(input_path, 'r') as f:
    reader = csv.DictReader(f)
    for row in reader:
        # Add dataset metadata
        row['dataset_id'] = {dataset_id}
        row['table_name'] = '{table_name}'
        if '{date_column}' in row:
            row['date_column'] = row['{date_column}']
        data.append(row)

with open(output_path, 'w') as f:
    json.dump(data, f, indent=2)

print(f"Processed {{len(data)}} records")
            """
        ],
        volumes={str(Path.cwd()): {"bind": "/data", "mode": "rw"}},
        auto_remove=True
    )
    
    result = container.run()
    if result.status_code != 0:
        raise RuntimeError(f"Container failed with exit code: {result.status_code}")
    
    return output_file


@task(retries=1)
def geocode_stations(
    input_file: str = "table_data_2.json",
    output_file: str = "reconciled_table_2.json",
    column_name: str = "location",
    reconciliator_id: str = "geocodingHere",
    dataset_id: int = 2
) -> str:
    """
    Geocode station locations using HERE API.
    Uses container_run mechanism.
    """
    # Get API key from Prefect Secret
    here_api_key = Secret.load("here-api-key").get()
    
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python", "-c",
            f"""
import json
import requests
import sys
import os

input_path = '/data/{input_file}'
output_path = '/data/{output_file}'
api_key = '{here_api_key}'

if not os.path.exists(input_path):
    print(f"Input file {{input_path}} not found")
    sys.exit(1)

with open(input_path, 'r') as f:
    data = json.load(f)

geocoded_data = []
for record in data:
    location = record.get('{column_name}', '')
    if location:
        # Simulate HERE Geocoding API call
        # In production, use actual HERE API endpoint
        url = f"https://geocode.search.hereapi.com/v1/geocode"
        params = {{
            'q': location,
            'apiKey': api_key
        }}
        try:
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            geocode_result = response.json()
            
            # Extract relevant geocoding data
            if geocode_result.get('items'):
                item = geocode_result['items'][0]
                record['latitude'] = item['position']['lat']
                record['longitude'] = item['position']['lng']
                record['address'] = item['address']['label']
                record['geocoded'] = True
            else:
                record['geocoded'] = False
        except Exception as e:
            print(f"Geocoding failed for {{location}}: {{e}}")
            record['geocoded'] = False
    else:
        record['geocoded'] = False
    
    record['reconciliator_id'] = '{reconciliator_id}'
    record['dataset_id'] = {dataset_id}
    geocoded_data.append(record)

with open(output_path, 'w') as f:
    json.dump(geocoded_data, f, indent=2)

print(f"Geocoded {{len(geocoded_data)}} records")
            """
        ],
        volumes={str(Path.cwd()): {"bind": "/data", "mode": "rw"}},
        auto_remove=True
    )
    
    result = container.run()
    if result.status_code != 0:
        raise RuntimeError(f"Container failed with exit code: {result.status_code}")
    
    return output_file


@task(retries=1)
def fetch_historical_weather(
    input_file: str = "reconciled_table_2.json",
    output_file: str = "open_meteo_2.json"
) -> str:
    """
    Fetch historical weather data for station locations.
    Uses container_run mechanism.
    """
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python", "-c",
            f"""
import json
import requests
from datetime import datetime, timedelta
import sys
import os

input_path = '/data/{input_file}'
output_path = '/data/{output_file}'

if not os.path.exists(input_path):
    print(f"Input file {{input_path}} not found")
    sys.exit(1)

with open(input_path, 'r') as f:
    data = json.load(f)

enriched_data = []
for record in data:
    if record.get('geocoded') and 'latitude' in record and 'longitude' in record:
        lat = record['latitude']
        lon = record['longitude']
        
        # Calculate date range (last 30 days)
        end_date = datetime.now()
        start_date = end_date - timedelta(days=30)
        
        # OpenMeteo API call
        url = "https://archive-api.open-meteo.com/v1/archive"
        params = {{
            'latitude': lat,
            'longitude': lon,
            'start_date': start_date.strftime('%Y-%m-%d'),
            'end_date': end_date.strftime('%Y-%m-%d'),
            'daily': 'temperature_2m_max,temperature_2m_min,precipitation_sum',
            'timezone': 'UTC'
        }}
        
        try:
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            weather_data = response.json()
            
            # Calculate averages
            daily = weather_data.get('daily', {{}})
            if daily:
                temps_max = daily.get('temperature_2m_max', [])
                temps_min = daily.get('temperature_2m_min', [])
                precip = daily.get('precipitation_sum', [])
                
                record['avg_temp_max'] = sum(temps_max) / len(temps_max) if temps_max else None
                record['avg_temp_min'] = sum(temps_min) / len(temps_min) if temps_min else None
                record['total_precipitation'] = sum(precip) if precip else None
                record['weather_data_days'] = len(temps_max)
            else:
                record['weather_data_days'] = 0
        except Exception as e:
            print(f"Weather fetch failed for {{lat}},{{lon}}: {{e}}")
            record['weather_data_days'] = 0
    else:
        record['weather_data_days'] = 0
    
    enriched_data.append(record)

with open(output_path, 'w') as f:
    json.dump(enriched_data, f, indent=2)

print(f"Weather data fetched for {{len(enriched_data)}} records")
            """
        ],
        volumes={str(Path.cwd()): {"bind": "/data", "mode": "rw"}},
        auto_remove=True
    )
    
    result = container.run()
    if result.status_code != 0:
        raise RuntimeError(f"Container failed with exit code: {result.status_code}")
    
    return output_file


@task(retries=1)
def classify_land_use(
    input_file: str = "open_meteo_2.json",
    output_file: str = "land_use_2.json"
) -> str:
    """
    Classify surrounding land use for each station using Geoapify API.
    Uses container_run mechanism.
    """
    # Get API key from Prefect Secret
    geoapify_key = Secret.load("geoapify-api-key").get()
    
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python", "-c",
            f"""
import json
import requests
import sys
import os

input_path = '/data/{input_file}'
output_path = '/data/{output_file}'
api_key = '{geoapify_key}'

if not os.path.exists(input_path):
    print(f"Input file {{input_path}} not found")
    sys.exit(1)

with open(input_path, 'r') as f:
    data = json.load(f)

classified_data = []
for record in data:
    if record.get('geocoded') and 'latitude' in record and 'longitude' in record:
        lat = record['latitude']
        lon = record['longitude']
        
        # Geoapify Places API for land use classification
        url = "https://api.geoapify.com/v2/places"
        params = {{
            'categories': 'landuse',
            'filter': f'circle:{{lon}},{{lat}},1000',
            'limit': 10,
            'apiKey': api_key
        }}
        
        try:
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            places_data = response.json()
            
            land_use_types = []
            if 'features' in places_data:
                for feature in places_data['features']:
                    props = feature.get('properties', {{}})
                    category = props.get('categories', '').split(',')[0] if props.get('categories') else 'unknown'
                    if category and category not in land_use_types:
                        land_use_types.append(category)
            
            record['land_use_types'] = land_use_types
            record['land_use_count'] = len(land_use_types)
            record['primary_land_use'] = land_use_types[0] if land_use_types else 'unknown'
        except Exception as e:
            print(f"Land use classification failed for {{lat}},{{lon}}: {{e}}")
            record['land_use_types'] = []
            record['land_use_count'] = 0
            record['primary_land_use'] = 'unknown'
    else:
        record['land_use_types'] = []
        record['land_use_count'] = 0
        record['primary_land_use'] = 'unknown'
    
    classified_data.append(record)

with open(output_path, 'w') as f:
    json.dump(classified_data, f, indent=2)

print(f"Land use classified for {{len(classified_data)}} records")
            """
        ],
        volumes={str(Path.cwd()): {"bind": "/data", "mode": "rw"}},
        auto_remove=True
    )
    
    result = container.run()
    if result.status_code != 0:
        raise RuntimeError(f"Container failed with exit code: {result.status_code}")
    
    return output_file


@task(retries=1)
def fetch_population_density(
    input_file: str = "land_use_2.json",
    output_file: str = "pop_density_2.json"
) -> str:
    """
    Add population-density context using WorldPop API.
    Uses container_run mechanism.
    """
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python", "-c",
            f"""
import json
import requests
import sys
import os

input_path = '/data/{input_file}'
output_path = '/data/{output_file}'

if not os.path.exists(input_path):
    print(f"Input file {{input_path}} not found")
    sys.exit(1)

with open(input_path, 'r') as f:
    data = json.load(f)

enriched_data = []
for record in data:
    if record.get('geocoded') and 'latitude' in record and 'longitude' in record:
        lat = record['latitude']
        lon = record['longitude']
        
        # WorldPop API for population density
        # Using WorldPop Pixels API (simplified example)
        url = f"https://api.worldpop.org/v1/services/stats"
        params = {{
            'latitude': lat,
            'longitude': lon,
            'year': 2020,
            'dataset': 'wpgppop'
        }}
        
        try:
            response = requests.get(url, params=params, timeout=30)
            if response.status_code == 200:
                pop_data = response.json()
                record['population_density'] = pop_data.get('population_density', 0)
                record['total_population'] = pop_data.get('total_population', 0)
            else:
                record['population_density'] = 0
                record['total_population'] = 0
        except Exception as e:
            print(f"Population data fetch failed for {{lat}},{{lon}}: {{e}}")
            record['population_density'] = 0
            record['total_population'] = 0
    else:
        record['population_density'] = 0
        record['total_population'] = 0
    
    enriched_data.append(record)

with open(output_path, 'w') as f:
    json.dump(enriched_data, f, indent=2)

print(f"Population density added for {{len(enriched_data)}} records")
            """
        ],
        volumes={str(Path.cwd()): {"bind": "/data", "mode": "rw"}},
        auto_remove=True
    )
    
    result = container.run()
    if result.status_code != 0:
        raise RuntimeError(f"Container failed with exit code: {result.status_code}")
    
    return output_file


@task(retries=1)
def calculate_risk_score(
    input_file: str = "pop_density_2.json",
    output_file: str = "column_extended_2.json"
) -> str:
    """
    Compute composite environmental risk score.
    Uses container_run mechanism.
    """
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python", "-c",
            f"""
import json
import sys
import os

input_path = '/data/{input_file}'
output_path = '/data/{output_file}'

if not os.path.exists(input_path):
    print(f"Input file {{input_path}} not found")
    sys.exit(1)

with open(input_path, 'r') as f:
    data = json.load(f)

scored_data = []
for record in data:
    # Calculate risk score based on available data
    # This is a simplified example - adjust formula as needed
    risk_score = 0.0
    factors = []
    
    # Factor 1: Population density (higher density = higher risk)
    pop_density = record.get('population_density', 0)
    if pop_density > 0:
        pop_factor = min(pop_density / 1000, 1.0)  # Normalize to 0-1
        risk_score += pop_factor * 0.3
        factors.append(f"pop_density:{pop_factor:.2f}")
    
    # Factor 2: Precipitation (more precipitation = higher risk)
    precipitation = record.get('total_precipitation', 0)
    if precipitation is not None:
        precip_factor = min(precipitation / 100, 1.0)  # Normalize to 0-1
        risk_score += precip_factor * 0.25
        factors.append(f"precipitation:{precip_factor:.2f}")
    
    # Factor 3: Land use diversity (more types = potentially higher risk)
    land_use_count = record.get('land_use_count', 0)
    if land_use_count > 0:
        land_use_factor = min(land_use_count / 5, 1.0)  # Normalize to 0-1
        risk_score += land_use_factor * 0.2
        factors.append(f"land_use_diversity:{land_use_factor:.2f}")
    
    # Factor 4: Temperature extremes
    temp_max = record.get('avg_temp_max')
    temp_min = record.get('avg_temp_min')
    if temp_max is not None and temp_min is not None:
        temp_range = abs(temp_max - temp_min)
        temp_factor = min(temp_range / 20, 1.0)  # Normalize to 0-1
        risk_score += temp_factor * 0.25
        factors.append(f"temp_range:{temp_factor:.2f}")
    
    # Ensure score is between 0 and 1
    risk_score = min(max(risk_score, 0.0), 1.0)
    
    record['risk_score'] = risk_score
    record['risk_factors'] = factors
    record['risk_category'] = 'low' if risk_score < 0.3 else 'medium' if risk_score < 0.7 else 'high'
    
    scored_data.append(record)

with open(output_path, 'w') as f:
    json.dump(scored_data, f, indent=2)

print(f"Risk scores calculated for {{len(scored_data)}} records")
            """
        ],
        volumes={str(Path.cwd()): {"bind": "/data", "mode": "rw"}},
        auto_remove=True
    )
    
    result = container.run()
    if result.status_code != 0:
        raise RuntimeError(f"Container failed with exit code: {result.status_code}")
    
    return output_file


@task(retries=1)
def save_environmental_dataset(
    input_file: str = "column_extended_2.json",
    output_file: str = "enriched_data_2.csv"
) -> str:
    """
    Materialize final enriched environmental dataset as CSV.
    Uses container_run mechanism.
    """
    container = DockerContainer(
        image="python:3.9-slim",
        command=[
            "python", "-c",
            f"""
import json
import csv
import sys
import os

input_path = '/data/{input_file}'
output_path = '/data/{output_file}'

if not os.path.exists(input_path):
    print(f"Input file {{input_path}} not found")
    sys.exit(1)

with open(input_path, 'r') as f:
    data = json.load(f)

if not data:
    print("No data to process")
    sys.exit(0)

# Define CSV columns - include all relevant fields
fieldnames = set()
for record in data:
    fieldnames.update(record.keys())

# Ensure consistent field order
ordered_fields = [
    'station_id', 'location', 'latitude', 'longitude', 'address',
    'installation_date', 'dataset_id', 'table_name',
    'avg_temp_max', 'avg_temp_min', 'total_precipitation', 'weather_data_days',
    'land_use_types', 'land_use_count', 'primary_land_use',
    'population_density', 'total_population',
    'risk_score', 'risk_factors', 'risk_category', 'geocoded'
]

# Add any missing fields from ordered_fields that exist in data
for field in ordered_fields:
    if field in fieldnames:
        continue
    fieldnames.discard(field)

# Combine ordered fields with remaining fields
all_fields = [f for f in ordered_fields if f in fieldnames] + sorted(fieldnames - set(ordered_fields))

with open(output_path, 'w', newline='') as f:
    writer = csv.DictWriter(f, fieldnames=all_fields)
    writer.writeheader()
    
    for record in data:
        # Flatten list fields for CSV
        flat_record = {{}}
        for key, value in record.items():
            if isinstance(value, list):
                flat_record[key] = ';'.join(str(v) for v in value)
            else:
                flat_record[key] = value
        writer.writerow(flat_record)

print(f"Saved {{len(data)}} records to CSV")
            """
        ],
        volumes={str(Path.cwd()): {"bind": "/data", "mode": "rw"}},
        auto_remove=True
    )
    
    result = container.run()
    if result.status_code != 0:
        raise RuntimeError(f"Container failed with exit code: {result.status_code}")
    
    return output_file


@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline():
    """
    Main pipeline flow for environmental monitoring network.
    Enrich station data with geocoding, weather, land-use, and demographic context,
    then compute environmental risk scores and save final dataset.
    """
    # Linear execution as specified in dependencies
    table_data = load_and_modify_stations()
    reconciled_data = geocode_stations(table_data)
    weather_data = fetch_historical_weather(reconciled_data)
    land_use_data = classify_land_use(weather_data)
    population_data = fetch_population_density(land_use_data)
    risk_scored_data = calculate_risk_score(population_data)
    final_dataset = save_environmental_dataset(risk_scored_data)
    
    return final_dataset


if __name__ == "__main__":
    # Schedule deployment would be configured via Prefect UI/API
    # Example: @flow(schedule=CronSchedule(cron="0 0 * * *"))
    environmental_monitoring_pipeline()