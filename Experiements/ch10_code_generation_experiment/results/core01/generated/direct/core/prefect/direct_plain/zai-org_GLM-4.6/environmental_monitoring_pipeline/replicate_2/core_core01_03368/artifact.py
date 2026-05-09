import json
import subprocess
import tempfile
from pathlib import Path
from typing import Dict, Any

from prefect import flow, task


@task(retries=1)
def load_and_modify_stations(
    input_file: str = "stations.csv",
    output_file: str = "table_data_2.json",
    dataset_id: int = 2,
    date_column: str = "installation_date",
    table_name: str = "JOT_"
) -> Dict[str, Any]:
    """Load and format station data from CSV into structured JSON."""
    # Simulate container run with subprocess
    cmd = [
        "python", "-c", f"""
import json
import pandas as pd
import sys

# Load CSV data
try:
    df = pd.read_csv('{input_file}')
    # Format data
    formatted_data = {{
        'dataset_id': {dataset_id},
        'table_name': '{table_name}',
        'date_column': '{date_column}',
        'records': df.to_dict('records')
    }}
    
    # Save to JSON
    with open('{output_file}', 'w') as f:
        json.dump(formatted_data, f, indent=2)
    
    print(f"Successfully processed {{len(df)}} records")
except Exception as e:
    print(f"Error: {{e}}", file=sys.stderr)
    sys.exit(1)
"""
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Container run failed: {result.stderr}")
    
    # Load and return the processed data
    with open(output_file, 'r') as f:
        return json.load(f)


@task(retries=1)
def geocode_stations(
    input_data: Dict[str, Any],
    output_file: str = "reconciled_table_2.json",
    column_name: str = "location",
    reconciliator_id: str = "geocodingHere",
    dataset_id: int = 2
) -> Dict[str, Any]:
    """Geocode station locations using HERE API."""
    # Simulate container run with subprocess
    cmd = [
        "python", "-c", f"""
import json
import sys

# Load input data
with open('{output_file.replace('reconciled', 'table_data')}', 'r') as f:
    data = json.load(f)

# Simulate geocoding
geocoded_records = []
for record in data.get('records', []):
    location = record.get('{column_name}', '')
    # Simulate API call
    geocoded_record = record.copy()
    geocoded_record.update({{
        'latitude': 40.7128 + hash(location) % 100 * 0.01,
        'longitude': -74.0060 + hash(location) % 100 * 0.01,
        'geocoded': True,
        'reconciliator': '{reconciliator_id}'
    }})
    geocoded_records.append(geocoded_record)

# Save geocoded data
geocoded_data = {{
    'dataset_id': {dataset_id},
    'table_name': data.get('table_name', ''),
    'date_column': data.get('date_column', ''),
    'records': geocoded_records
}}

with open('{output_file}', 'w') as f:
    json.dump(geocoded_data, f, indent=2)

print(f"Successfully geocoded {{len(geocoded_records)}} records")
"""
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Container run failed: {result.stderr}")
    
    with open(output_file, 'r') as f:
        return json.load(f)


@task(retries=1)
def fetch_historical_weather(
    input_data: Dict[str, Any],
    output_file: str = "open_meteo_2.json"
) -> Dict[str, Any]:
    """Fetch historical weather data for station locations."""
    cmd = [
        "python", "-c", f"""
import json
import sys

# Load input data
with open('{output_file.replace('open_meteo', 'reconciled_table')}', 'r') as f:
    data = json.load(f)

# Simulate weather data fetching
weather_enriched_records = []
for record in data.get('records', []):
    lat = record.get('latitude', 0)
    lon = record.get('longitude', 0)
    
    # Simulate OpenMeteo API response
    weather_record = record.copy()
    weather_record.update({{
        'avg_temperature': 15.0 + (lat % 20),
        'avg_precipitation': 50.0 + (lon % 50),
        'weather_source': 'OpenMeteo'
    }})
    weather_enriched_records.append(weather_record)

# Save weather-enriched data
weather_data = {{
    'dataset_id': data.get('dataset_id'),
    'table_name': data.get('table_name', ''),
    'date_column': data.get('date_column', ''),
    'records': weather_enriched_records
}}

with open('{output_file}', 'w') as f:
    json.dump(weather_data, f, indent=2)

print(f"Successfully fetched weather for {{len(weather_enriched_records)}} records")
"""
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Container run failed: {result.stderr}")
    
    with open(output_file, 'r') as f:
        return json.load(f)


@task(retries=1)
def classify_land_use(
    input_data: Dict[str, Any],
    output_file: str = "land_use_2.json"
) -> Dict[str, Any]:
    """Classify surrounding land use for each station."""
    cmd = [
        "python", "-c", f"""
import json
import sys

# Load input data
with open('{output_file.replace('land_use', 'open_meteo')}', 'r') as f:
    data = json.load(f)

# Simulate land use classification
land_use_records = []
for record in data.get('records', []):
    lat = record.get('latitude', 0)
    lon = record.get('longitude', 0)
    
    # Simulate Geoapify API response
    land_use_record = record.copy()
    land_use_record.update({{
        'land_use_class': ['urban', 'rural', 'industrial', 'forest'][abs(int(lat)) % 4],
        'land_use_confidence': 0.8 + (abs(int(lon)) % 20) / 100,
        'land_use_source': 'Geoapify'
    }})
    land_use_records.append(land_use_record)

# Save land use data
land_use_data = {{
    'dataset_id': data.get('dataset_id'),
    'table_name': data.get('table_name', ''),
    'date_column': data.get('date_column', ''),
    'records': land_use_records
}}

with open('{output_file}', 'w') as f:
    json.dump(land_use_data, f, indent=2)

print(f"Successfully classified land use for {{len(land_use_records)}} records")
"""
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Container run failed: {result.stderr}")
    
    with open(output_file, 'r') as f:
        return json.load(f)


@task(retries=1)
def fetch_population_density(
    input_data: Dict[str, Any],
    output_file: str = "pop_density_2.json"
) -> Dict[str, Any]:
    """Add population-density context for each station."""
    cmd = [
        "python", "-c", f"""
import json
import sys

# Load input data
with open('{output_file.replace('pop_density', 'land_use')}', 'r') as f:
    data = json.load(f)

# Simulate population density fetching
pop_density_records = []
for record in data.get('records', []):
    lat = record.get('latitude', 0)
    lon = record.get('longitude', 0)
    
    # Simulate WorldPop API response
    pop_record = record.copy()
    pop_record.update({{
        'population_density': 100 + abs(int(lat * lon)) % 1000,
        'population_source': 'WorldPop'
    }})
    pop_density_records.append(pop_record)

# Save population density data
pop_data = {{
    'dataset_id': data.get('dataset_id'),
    'table_name': data.get('table_name', ''),
    'date_column': data.get('date_column', ''),
    'records': pop_density_records
}}

with open('{output_file}', 'w') as f:
    json.dump(pop_data, f, indent=2)

print(f"Successfully fetched population density for {{len(pop_density_records)}} records")
"""
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Container run failed: {result.stderr}")
    
    with open(output_file, 'r') as f:
        return json.load(f)


@task(retries=1)
def calculate_risk_score(
    input_data: Dict[str, Any],
    output_file: str = "column_extended_2.json"
) -> Dict[str, Any]:
    """Compute a composite environmental risk score."""
    cmd = [
        "python", "-c", f"""
import json
import sys

# Load input data
with open('{output_file.replace('column_extended', 'pop_density')}', 'r') as f:
    data = json.load(f)

# Calculate risk scores
risk_scored_records = []
for record in data.get('records', []):
    # Extract factors
    temp = record.get('avg_temperature', 15)
    precip = record.get('avg_precipitation', 50)
    pop_density = record.get('population_density', 100)
    land_use = record.get('land_use_class', 'urban')
    
    # Simple risk scoring formula
    risk_factors = {{
        'urban': 1.5,
        'industrial': 2.0,
        'rural': 1.0,
        'forest': 0.5
    }}
    
    risk_score = (temp / 30) * 0.3 + (precip / 100) * 0.2 + (pop_density / 1000) * 0.3 + risk_factors.get(land_use, 1.0) * 0.2
    risk_score = min(max(risk_score, 0), 1)  # Normalize to 0-1
    
    risk_record = record.copy()
    risk_record.update({{
        'environmental_risk_score': risk_score,
        'risk_level': 'high' if risk_score > 0.7 else 'medium' if risk_score > 0.4 else 'low'
    }})
    risk_scored_records.append(risk_record)

# Save risk-scored data
risk_data = {{
    'dataset_id': data.get('dataset_id'),
    'table_name': data.get('table_name', ''),
    'date_column': data.get('date_column', ''),
    'records': risk_scored_records
}}

with open('{output_file}', 'w') as f:
    json.dump(risk_data, f, indent=2)

print(f"Successfully calculated risk scores for {{len(risk_scored_records)}} records")
"""
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Container run failed: {result.stderr}")
    
    with open(output_file, 'r') as f:
        return json.load(f)


@task(retries=1)
def save_environmental_dataset(
    input_data: Dict[str, Any],
    output_file: str = "enriched_data_2.csv"
) -> str:
    """Materialize the final enriched environmental dataset."""
    cmd = [
        "python", "-c", f"""
import json
import pandas as pd
import sys

# Load input data
with open('{output_file.replace('csv', 'json').replace('enriched_data', 'column_extended')}', 'r') as f:
    data = json.load(f)

# Convert to DataFrame and save as CSV
df = pd.DataFrame(data.get('records', []))
df.to_csv('{output_file}', index=False)

print(f"Successfully saved enriched dataset with {{len(df)}} records to {output_file}")
"""
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Container run failed: {result.stderr}")
    
    return output_file


@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline() -> str:
    """Enrich station data with geocoding, weather, land-use, and demographic context."""
    # Step 1: Load and modify stations
    table_data = load_and_modify_stations.submit()
    
    # Step 2: Geocode stations
    reconciled_data = geocode_stations.submit(table_data)
    
    # Step 3: Fetch historical weather
    weather_data = fetch_historical_weather.submit(reconciled_data)
    
    # Step 4: Classify land use
    land_use_data = classify_land_use.submit(weather_data)
    
    # Step 5: Fetch population density
    pop_density_data = fetch_population_density.submit(land_use_data)
    
    # Step 6: Calculate risk score
    risk_scored_data = calculate_risk_score.submit(pop_density_data)
    
    # Step 7: Save final dataset
    final_output = save_environmental_dataset.submit(risk_scored_data)
    
    return final_output.result()


if __name__ == "__main__":
    # For deployment scheduling, configure via Prefect UI or CLI
    environmental_monitoring_pipeline()