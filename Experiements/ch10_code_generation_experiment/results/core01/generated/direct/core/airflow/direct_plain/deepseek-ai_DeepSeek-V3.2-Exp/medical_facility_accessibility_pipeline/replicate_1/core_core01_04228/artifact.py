import json
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="medical_facility_accessibility_pipeline",
    default_args=default_args,
    description="Format medical facility data, geocode addresses, compute distances, and save enriched dataset.",
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["urban_planning", "geospatial"],
) as dag:

    # Define common paths and environment variables
    data_dir = "/tmp/medical/data"
    docker_url = "unix://var/run/docker.sock"
    # Assuming a generic image for data processing tasks; replace with actual image if known.
    default_image = "python:3.9-slim"
    # Environment variables for tasks (e.g., HERE API key should be set externally)
    common_env = {
        "DATA_DIR": data_dir,
        # "HERE_API_KEY": "{{ var.value.get('here_api_key', '') }}",  # Example if using Airflow Variables
    }

    # Sensors for input files
    wait_for_facilities_csv = FileSensor(
        task_id="wait_for_facilities_csv",
        filepath=os.path.join(data_dir, "facilities.csv"),
        fs_conn_id="fs_default",  # Assumes a file system connection is configured
        poke_interval=30,
        timeout=300,
        mode="poke",
    )

    wait_for_transport_stops = FileSensor(
        task_id="wait_for_transport_stops",
        filepath=os.path.join(data_dir, "transport_stops.geojson"),
        fs_conn_id="fs_default",
        poke_interval=30,
        timeout=300,
        mode="poke",
    )

    wait_for_residential_areas = FileSensor(
        task_id="wait_for_residential_areas",
        filepath=os.path.join(data_dir, "residential_areas.geojson"),
        fs_conn_id="fs_default",
        poke_interval=30,
        timeout=300,
        mode="poke",
    )

    # Task 1: load_and_modify_facilities
    load_and_modify_facilities = DockerOperator(
        task_id="load_and_modify_facilities",
        image=default_image,
        docker_url=docker_url,
        network_mode="bridge",
        environment={
            **common_env,
            "DATASET_ID": "2",
            "TABLE_NAME": "JOT_",
        },
        command=[
            "python",
            "-c",
            """
import json, csv, os, sys
input_path = os.path.join(os.environ['DATA_DIR'], 'facilities.csv')
output_path = os.path.join(os.environ['DATA_DIR'], 'table_data_2.json')
with open(input_path, 'r') as f:
    reader = csv.DictReader(f)
    data = [row for row in reader]
with open(output_path, 'w') as f:
    json.dump(data, f)
print(f"Processed {len(data)} records")
            """,
        ],
        volumes=[f"{data_dir}:{data_dir}"],
        retries=1,
    )

    # Task 2: geocode_facilities
    geocode_facilities = DockerOperator(
        task_id="geocode_facilities",
        image=default_image,
        docker_url=docker_url,
        network_mode="bridge",
        environment={
            **common_env,
            "DATASET_ID": "2",
            "COLUMN_NAME": "address",
            "RECONCILIATOR_ID": "geocodingHere",
            # In practice, HERE_API_KEY should be passed securely
            "HERE_API_KEY": "{{ var.value.get('here_api_key', '') }}",
        },
        command=[
            "python",
            "-c",
            """
import json, os, sys, requests
input_path = os.path.join(os.environ['DATA_DIR'], 'table_data_2.json')
output_path = os.path.join(os.environ['DATA_DIR'], 'reconciled_table_2.json')
with open(input_path, 'r') as f:
    data = json.load(f)
api_key = os.environ.get('HERE_API_KEY')
if not api_key:
    raise ValueError("HERE_API_KEY not set")
# Simulate geocoding - replace with actual HERE API call
for item in data:
    item['geocoded'] = {'lat': 0.0, 'lng': 0.0}
with open(output_path, 'w') as f:
    json.dump(data, f)
print(f"Geocoded {len(data)} records")
            """,
        ],
        volumes=[f"{data_dir}:{data_dir}"],
        retries=1,
    )

    # Task 3: calc_distance_public_transport
    calc_distance_public_transport = DockerOperator(
        task_id="calc_distance_public_transport",
        image=default_image,
        docker_url=docker_url,
        network_mode="bridge",
        environment={
            **common_env,
            "EXTENDER_ID": "spatialDistanceCalculator",
            "TARGET_LAYER": "public_transport",
            "OUTPUT_COLUMN": "distance_to_pt",
        },
        command=[
            "python",
            "-c",
            """
import json, os, sys
input_path = os.path.join(os.environ['DATA_DIR'], 'reconciled_table_2.json')
transport_path = os.path.join(os.environ['DATA_DIR'], 'transport_stops.geojson')
output_path = os.path.join(os.environ['DATA_DIR'], 'distance_pt_2.json')
with open(input_path, 'r') as f:
    data = json.load(f)
with open(transport_path, 'r') as f:
    transport = json.load(f)
# Simulate distance calculation
for item in data:
    item['distance_to_pt'] = 1.5  # dummy distance
with open(output_path, 'w') as f:
    json.dump(data, f)
print(f"Calculated distances for {len(data)} records")
            """,
        ],
        volumes=[f"{data_dir}:{data_dir}"],
        retries=1,
    )

    # Task 4: calc_distance_residential
    calc_distance_residential = DockerOperator(
        task_id="calc_distance_residential",
        image=default_image,
        docker_url=docker_url,
        network_mode="bridge",
        environment=common_env,
        command=[
            "python",
            "-c",
            """
import json, os, sys
input_path = os.path.join(os.environ['DATA_DIR'], 'distance_pt_2.json')
residential_path = os.path.join(os.environ['DATA_DIR'], 'residential_areas.geojson')
output_path = os.path.join(os.environ['DATA_DIR'], 'column_extended_2.json')
with open(input_path, 'r') as f:
    data = json.load(f)
with open(residential_path, 'r') as f:
    residential = json.load(f)
# Simulate residential distance calculation
for item in data:
    item['distance_to_residential'] = 2.5  # dummy distance
with open(output_path, 'w') as f:
    json.dump(data, f)
print(f"Calculated residential distances for {len(data)} records")
            """,
        ],
        volumes=[f"{data_dir}:{data_dir}"],
        retries=1,
    )

    # Task 5: save_accessibility_data
    save_accessibility_data = DockerOperator(
        task_id="save_accessibility_data",
        image=default_image,
        docker_url=docker_url,
        network_mode="bridge",
        environment=common_env,
        command=[
            "python",
            "-c",
            """
import json, csv, os, sys
input_path = os.path.join(os.environ['DATA_DIR'], 'column_extended_2.json')
output_path = os.path.join(os.environ['DATA_DIR'], 'enriched_data_2.csv')
with open(input_path, 'r') as f:
    data = json.load(f)
if data:
    keys = data[0].keys()
    with open(output_path, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=keys)
        writer.writeheader()
        writer.writerows(data)
print(f"Saved {len(data)} records to CSV")
            """,
        ],
        volumes=[f"{data_dir}:{data_dir}"],
        retries=1,
    )

    # Define dependencies
    (
        [wait_for_facilities_csv, wait_for_transport_stops, wait_for_residential_areas]
        >> load_and_modify_facilities
        >> geocode_facilities
        >> calc_distance_public_transport
        >> calc_distance_residential
        >> save_accessibility_data
    )