from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator

with DAG(
    dag_id="medical_facility_accessibility_pipeline",
    dag_display_name="medical_facility_accessibility_v1",
    description="Format medical facility data, geocode facility addresses, compute distance to public transport and residential zones, and save an enriched accessibility dataset.",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    default_args={
        "retries": 1,
    },
    tags=["urban_planning", "geospatial", "batch"],
) as dag:
    
    load_and_modify_facilities = DockerOperator(
        task_id="load_and_modify_facilities",
        image="python:3.9-slim",
        command=[
            "python", "-c",
            """
import pandas as pd
import json
import os

# Load facilities data
input_path = '/tmp/medical/data/facilities.csv'
output_path = '/tmp/medical/data/table_data_2.json'

df = pd.read_csv(input_path)

# Format data as structured JSON
data = {
    'dataset_id': 2,
    'table_name': 'JOT_',
    'records': df.to_dict('records')
}

# Ensure output directory exists
os.makedirs(os.path.dirname(output_path), exist_ok=True)

# Save to JSON
with open(output_path, 'w') as f:
    json.dump(data, f, indent=2)

print(f"Successfully processed {len(df)} facilities")
            """
        ],
        mounts=[
            {"source": "/tmp/medical/data", "target": "/tmp/medical/data", "type": "bind"}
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
input_path = '/tmp/medical/data/table_data_2.json'
output_path = '/tmp/medical/data/reconciled_table_2.json'

with open(input_path, 'r') as f:
    data = json.load(f)

# Geocode each facility using HERE Maps API
# Note: In production, use proper API key from Airflow Variables/Connections
API_KEY = os.getenv('HERE_API_KEY', 'demo_key')
BASE_URL = 'https://geocode.search.hereapi.com/v1/geocode'

geocoded_records = []
for record in data['records']:
    address = record.get('address', '')
    if address:
        params = {
            'q': address,
            'apiKey': API_KEY
        }
        try:
            response = requests.get(BASE_URL, params=params)
            if response.status_code == 200:
                result = response.json()
                if result.get('items'):
                    location = result['items'][0]['position']
                    record['latitude'] = location['lat']
                    record['longitude'] = location['lng']
                    record['geocoded'] = True
                else:
                    record['geocoded'] = False
            else:
                record['geocoded'] = False
        except Exception as e:
            print(f"Geocoding failed for address {address}: {e}")
            record['geocoded'] = False
    else:
        record['geocoded'] = False
    
    geocoded_records.append(record)

# Prepare output data
output_data = {
    'dataset_id': 2,
    'column_name': 'address',
    'reconciliator_id': 'geocodingHere',
    'records': geocoded_records
}

# Save geocoded data
with open(output_path, 'w') as f:
    json.dump(output_data, f, indent=2)

print(f"Geocoded {len(geocoded_records)} facilities")
            """
        ],
        mounts=[
            {"source": "/tmp/medical/data", "target": "/tmp/medical/data", "type": "bind"}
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
import math
import os

# Load input data
input_path = '/tmp/medical/data/reconciled_table_2.json'
geojson_path = '/tmp/medical/data/transport_stops.geojson'
output_path = '/tmp/medical/data/distance_pt_2.json'

with open(input_path, 'r') as f:
    data = json.load(f)

with open(geojson_path, 'r') as f:
    transport_data = json.load(f)

# Extract transport stop coordinates
transport_stops = []
for feature in transport_data['features']:
    coords = feature['geometry']['coordinates']
    transport_stops.append({
        'longitude': coords[0],
        'latitude': coords[1]
    })

# Calculate distance to nearest public transport for each facility
def haversine_distance(lat1, lon1, lat2, lon2):
    R = 6371  # Earth radius in km
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (math.sin(dlat/2)**2 + 
         math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * 
         math.sin(dlon/2)**2)
    c = 2 * math.asin(math.sqrt(a))
    return R * c

records_with_distance = []
for record in data['records']:
    if record.get('geocoded') and record.get('latitude') and record.get('longitude'):
        min_distance = float('inf')
        for stop in transport_stops:
            distance = haversine_distance(
                record['latitude'], record['longitude'],
                stop['latitude'], stop['longitude']
            )
            min_distance = min(min_distance, distance)
        record['distance_to_pt'] = min_distance
    else:
        record['distance_to_pt'] = None
    records_with_distance.append(record)

# Prepare output data
output_data = {
    'extender_id': 'spatialDistanceCalculator',
    'target_layer': 'public_transport',
    'output_column': 'distance_to_pt',
    'records': records_with_distance
}

# Save results
with open(output_path, 'w') as f:
    json.dump(output_data, f, indent=2)

print(f"Calculated distances for {len(records_with_distance)} facilities")
            """
        ],
        mounts=[
            {"source": "/tmp/medical/data", "target": "/tmp/medical/data", "type": "bind"}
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
import math
import os

# Load input data
input_path = '/tmp/medical/data/distance_pt_2.json'
geojson_path = '/tmp/medical/data/residential_areas.geojson'
output_path = '/tmp/medical/data/column_extended_2.json'

with open(input_path, 'r') as f:
    data = json.load(f)

with open(geojson_path, 'r') as f:
    residential_data = json.load(f)

# Extract residential area centroids
residential_areas = []
for feature in residential_data['features']:
    if feature['geometry']['type'] == 'Polygon':
        coords = feature['geometry']['coordinates'][0]
        # Calculate centroid
        lat_sum = sum(c[1] for c in coords)
        lon_sum = sum(c[0] for c in coords)
        residential_areas.append({
            'latitude': lat_sum / len(coords),
            'longitude': lon_sum / len(coords)
        })

# Calculate distance to nearest residential area
def haversine_distance(lat1, lon1, lat2, lon2):
    R = 6371  # Earth radius in km
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (math.sin(dlat/2)**2 + 
         math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * 
         math.sin(dlon/2)**2)
    c = 2 * math.asin(math.sqrt(a))
    return R * c

records_with_residential_distance = []
for record in data['records']:
    if record.get('latitude') and record.get('longitude'):
        min_distance = float('inf')
        for area in residential_areas:
            distance = haversine_distance(
                record['latitude'], record['longitude'],
                area['latitude'], area['longitude']
            )
            min_distance = min(min_distance, distance)
        record['distance_to_residential'] = min_distance
    else:
        record['distance_to_residential'] = None
    records_with_residential_distance.append(record)

# Save extended data
with open(output_path, 'w') as f:
    json.dump({
        'records': records_with_residential_distance
    }, f, indent=2)

print(f"Calculated residential distances for {len(records_with_residential_distance)} facilities")
            """
        ],
        mounts=[
            {"source": "/tmp/medical/data", "target": "/tmp/medical/data", "type": "bind"}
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
input_path = '/tmp/medical/data/column_extended_2.json'
output_path = '/tmp/medical/data/enriched_data_2.csv'

with open(input_path, 'r') as f:
    data = json.load(f)

# Convert to DataFrame and save as CSV
df = pd.DataFrame(data['records'])

# Ensure output directory exists
os.makedirs(os.path.dirname(output_path), exist_ok=True)

# Save enriched dataset
df.to_csv(output_path, index=False)

print(f"Saved enriched accessibility data with {len(df)} records to {output_path}")
            """
        ],
        mounts=[
            {"source": "/tmp/medical/data", "target": "/tmp/medical/data", "type": "bind"}
        ],
        do_xcom_push=False,
    )

    # Define dependencies
    load_and_modify_facilities >> geocode_facilities
    geocode_facilities >> calc_distance_public_transport
    calc_distance_public_transport >> calc_distance_residential
    calc_distance_residential >> save_accessibility_data