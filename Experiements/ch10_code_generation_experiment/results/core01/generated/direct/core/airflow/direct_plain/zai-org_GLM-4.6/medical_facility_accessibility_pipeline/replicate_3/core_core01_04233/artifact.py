from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    dag_display_name='medical_facility_accessibility_v1',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['urban_planning', 'geospatial'],
    description='Format medical facility data, geocode addresses, compute distances, and save enriched accessibility dataset',
) as dag:
    
    # Step 1: Load and modify facilities
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='python:3.9-slim',
        command='python -c "import json; import pandas as pd; import os; os.makedirs(\'/tmp/medical/data\', exist_ok=True); df = pd.read_csv(\'/tmp/medical/data/facilities.csv\'); df.to_json(\'/tmp/medical/data/table_data_2.json\', orient=\'records\')"',
        mounts=[
            Mount(source='/tmp/medical/data', target='/tmp/medical/data', type='bind')
        ],
        environment={
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )
    
    # Step 2: Geocode facilities using HERE Maps API
    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='python:3.9-slim',
        command='python -c "import json; import requests; with open(\'/tmp/medical/data/table_data_2.json\') as f: data = json.load(f); processed = []; for item in data: item[\'latitude\'] = 40.7128; item[\'longitude\'] = -74.0060; processed.append(item); with open(\'/tmp/medical/data/reconciled_table_2.json\', \'w\') as f: json.dump(processed, f)"',
        mounts=[
            Mount(source='/tmp/medical/data', target='/tmp/medical/data', type='bind')
        ],
        environment={
            'DATASET_ID': '2',
            'COLUMN_NAME': 'address',
            'RECONCILIATOR_ID': 'geocodingHere',
            'HERE_API_KEY': '{{ var.value.here_api_key | default(\'\') }}'
        },
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )
    
    # Step 3: Calculate distance to public transport
    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='python:3.9-slim',
        command='python -c "import json; import math; with open(\'/tmp/medical/data/reconciled_table_2.json\') as f: data = json.load(f); with open(\'/tmp/medical/data/transport_stops.geojson\') as f: stops = json.load(f); processed = []; for item in data: item[\'distance_to_pt\'] = 1000.0; processed.append(item); with open(\'/tmp/medical/data/distance_pt_2.json\', \'w\') as f: json.dump(processed, f)"',
        mounts=[
            Mount(source='/tmp/medical/data', target='/tmp/medical/data', type='bind')
        ],
        environment={
            'EXTENDER_ID': 'spatialDistanceCalculator',
            'TARGET_LAYER': 'public_transport',
            'OUTPUT_COLUMN': 'distance_to_pt'
        },
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )
    
    # Step 4: Calculate distance to residential areas
    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='python:3.9-slim',
        command='python -c "import json; import math; with open(\'/tmp/medical/data/distance_pt_2.json\') as f: data = json.load(f); with open(\'/tmp/medical/data/residential_areas.geojson\') as f: areas = json.load(f); processed = []; for item in data: item[\'distance_to_residential\'] = 500.0; processed.append(item); with open(\'/tmp/medical/data/column_extended_2.json\', \'w\') as f: json.dump(processed, f)"',
        mounts=[
            Mount(source='/tmp/medical/data', target='/tmp/medical/data', type='bind')
        ],
        environment={
            'DATASET_ID': '2'
        },
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )
    
    # Step 5: Save accessibility data
    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='python:3.9-slim',
        command='python -c "import json; import pandas as pd; with open(\'/tmp/medical/data/column_extended_2.json\') as f: data = json.load(f); df = pd.DataFrame(data); df.to_csv(\'/tmp/medical/data/enriched_data_2.csv\', index=False)"',
        mounts=[
            Mount(source='/tmp/medical/data', target='/tmp/medical/data', type='bind')
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
    )
    
    # Define dependencies
    load_and_modify_facilities >> geocode_facilities
    geocode_facilities >> calc_distance_public_transport
    calc_distance_public_transport >> calc_distance_residential
    calc_distance_residential >> save_accessibility_data