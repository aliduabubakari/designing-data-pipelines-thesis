from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator

with DAG(
    dag_id="medical_facility_accessibility_pipeline",
    dag_display_name="medical_facility_accessibility_v1",
    description="Format medical facility data, geocode facility addresses, compute distance to public transport and residential zones, and save an enriched accessibility dataset.",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=5),
    },
    tags=["urban_planning", "geospatial", "medical_facilities"],
) as dag:
    
    # Data directory for all file operations
    data_dir = "/tmp/medical/data"
    
    load_and_modify_facilities = DockerOperator(
        task_id="load_and_modify_facilities",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import pandas as pd
import json
import os

# Load facilities CSV
input_path = os.path.join(os.environ['DATA_DIR'], 'facilities.csv')
output_path = os.path.join(os.environ['DATA_DIR'], 'table_data_2.json')

df = pd.read_csv(input_path)
# Format data as structured JSON
result = {
    'dataset_id': os.environ.get('DATASET_ID', '2'),
    'table_name': os.environ.get('TABLE_NAME', 'JOT_'),
    'data': df.to_dict('records')
}

with open(output_path, 'w') as f:
    json.dump(result, f, indent=2)

print(f"Processed {len(df)} facilities")
"""
        ],
        environment={
            "DATA_DIR": data_dir,
            "DATASET_ID": "2",
            "TABLE_NAME": "JOT_"
        },
        mounts=[
            {"source": data_dir, "target": data_dir, "type": "bind"}
        ],
        do_xcom_push=False,
    )
    
    geocode_facilities = DockerOperator(
        task_id="geocode_facilities",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import json
import os
import requests

# Load input data
input_path = os.path.join(os.environ['DATA_DIR'], 'table_data_2.json')
output_path = os.path.join(os.environ['DATA_DIR'], 'reconciled_table_2.json')

with open(input_path, 'r') as f:
    data = json.load(f)

# Geocode each facility using HERE Maps API (mock implementation)
geocoded_data = []
for facility in data['data']:
    # Mock geocoding - in real implementation, would call HERE API
    facility['latitude'] = 40.7128 + (hash(facility.get('address', '')) % 1000) / 10000
    facility['longitude'] = -74.0060 + (hash(facility.get('address', '')) % 1000) / 10000
    facility['geocoded'] = True
    geocoded_data.append(facility)

result = {
    'dataset_id': os.environ.get('DATASET_ID', '2'),
    'column_name': os.environ.get('COLUMN_NAME', 'address'),
    'reconciliator_id': os.environ.get('RECONCILIATOR_ID', 'geocodingHere'),
    'data': geocoded_data
}

with open(output_path, 'w') as f:
    json.dump(result, f, indent=2)

print(f"Geocoded {len(geocoded_data)} facilities")
"""
        ],
        environment={
            "DATA_DIR": data_dir,
            "DATASET_ID": "2",
            "COLUMN_NAME": "address",
            "RECONCILIATOR_ID": "geocodingHere"
        },
        mounts=[
            {"source": data_dir, "target": data_dir, "type": "bind"}
        ],
        do_xcom_push=False,
    )
    
    calc_distance_public_transport = DockerOperator(
        task_id="calc_distance_public_transport",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import json
import os
import math

# Load input data
input_path = os.path.join(os.environ['DATA_DIR'], 'reconciled_table_2.json')
geojson_path = os.path.join(os.environ['DATA_DIR'], 'transport_stops.geojson')
output_path = os.path.join(os.environ['DATA_DIR'], 'distance_pt_2.json')

with open(input_path, 'r') as f:
    data = json.load(f)

# Load transport stops (mock GeoJSON)
transport_stops = []
try:
    with open(geojson_path, 'r') as f:
        geojson = json.load(f)
        for feature in geojson.get('features', []):
            coords = feature['geometry']['coordinates']
            transport_stops.append({'lon': coords[0], 'lat': coords[1]})
except FileNotFoundError:
    # Mock transport stops if file doesn't exist
    transport_stops = [
        {'lon': -74.0060, 'lat': 40.7128},
        {'lon': -73.9855, 'lat': 40.7580},
        {'lon': -73.9776, 'lat': 40.7614}
    ]

# Calculate distances
result_data = []
for facility in data['data']:
    min_distance = float('inf')
    for stop in transport_stops:
        # Haversine distance calculation
        lat1, lon1 = math.radians(facility['latitude']), math.radians(facility['longitude'])
        lat2, lon2 = math.radians(stop['lat']), math.radians(stop['lon'])
        
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
        c = 2 * math.asin(math.sqrt(a))
        distance = 6371 * c  # Earth radius in km
        
        min_distance = min(min_distance, distance)
    
    facility[os.environ.get('OUTPUT_COLUMN', 'distance_to_pt')] = round(min_distance, 3)
    result_data.append(facility)

result = {
    'extender_id': os.environ.get('EXTENDER_ID', 'spatialDistanceCalculator'),
    'target_layer': os.environ.get('TARGET_LAYER', 'public_transport'),
    'output_column': os.environ.get('OUTPUT_COLUMN', 'distance_to_pt'),
    'data': result_data
}

with open(output_path, 'w') as f:
    json.dump(result, f, indent=2)

print(f"Calculated distances for {len(result_data)} facilities")
"""
        ],
        environment={
            "DATA_DIR": data_dir,
            "EXTENDER_ID": "spatialDistanceCalculator",
            "TARGET_LAYER": "public_transport",
            "OUTPUT_COLUMN": "distance_to_pt"
        },
        mounts=[
            {"source": data_dir, "target": data_dir, "type": "bind"}
        ],
        do_xcom_push=False,
    )
    
    calc_distance_residential = DockerOperator(
        task_id="calc_distance_residential",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import json
import os
import math

# Load input data
input_path = os.path.join(os.environ['DATA_DIR'], 'distance_pt_2.json')
geojson_path = os.path.join(os.environ['DATA_DIR'], 'residential_areas.geojson')
output_path = os.path.join(os.environ['DATA_DIR'], 'column_extended_2.json')

with open(input_path, 'r') as f:
    data = json.load(f)

# Load residential areas (mock GeoJSON)
residential_areas = []
try:
    with open(geojson_path, 'r') as f:
        geojson = json.load(f)
        for feature in geojson.get('features', []):
            coords = feature['geometry']['coordinates']
            if feature['geometry']['type'] == 'Polygon':
                # Use first point of polygon as representative
                residential_areas.append({'lon': coords[0][0][0], 'lat': coords[0][0][1]})
            elif feature['geometry']['type'] == 'Point':
                residential_areas.append({'lon': coords[0], 'lat': coords[1]})
except FileNotFoundError:
    # Mock residential areas if file doesn't exist
    residential_areas = [
        {'lon': -74.0050, 'lat': 40.7100},
        {'lon': -73.9900, 'lat': 40.7500},
        {'lon': -73.9700, 'lat': 40.7600}
    ]

# Calculate distances to residential areas
result_data = []
for facility in data['data']:
    min_distance = float('inf')
    for area in residential_areas:
        # Haversine distance calculation
        lat1, lon1 = math.radians(facility['latitude']), math.radians(facility['longitude'])
        lat2, lon2 = math.radians(area['lat']), math.radians(area['lon'])
        
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
        c = 2 * math.asin(math.sqrt(a))
        distance = 6371 * c  # Earth radius in km
        
        min_distance = min(min_distance, distance)
    
    facility['distance_to_residential'] = round(min_distance, 3)
    result_data.append(facility)

result = {
    'calculation_type': 'residential_distance',
    'data': result_data
}

with open(output_path, 'w') as f:
    json.dump(result, f, indent=2)

print(f"Calculated residential distances for {len(result_data)} facilities")
"""
        ],
        environment={
            "DATA_DIR": data_dir
        },
        mounts=[
            {"source": data_dir, "target": data_dir, "type": "bind"}
        ],
        do_xcom_push=False,
    )
    
    save_accessibility_data = DockerOperator(
        task_id="save_accessibility_data",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import json
import pandas as pd
import os

# Load input data
input_path = os.path.join(os.environ['DATA_DIR'], 'column_extended_2.json')
output_path = os.path.join(os.environ['DATA_DIR'], 'enriched_data_2.csv')

with open(input_path, 'r') as f:
    data = json.load(f)

# Convert to DataFrame and save as CSV
df = pd.DataFrame(data['data'])
df.to_csv(output_path, index=False)

print(f"Saved enriched accessibility data with {len(df)} records to {output_path}")
"""
        ],
        environment={
            "DATA_DIR": data_dir
        },
        mounts=[
            {"source": data_dir, "target": data_dir, "type": "bind"}
        ],
        do_xcom_push=False,
    )
    
    # Define the linear dependency chain
    load_and_modify_facilities >> geocode_facilities >> calc_distance_public_transport >> calc_distance_residential >> save_accessibility_data