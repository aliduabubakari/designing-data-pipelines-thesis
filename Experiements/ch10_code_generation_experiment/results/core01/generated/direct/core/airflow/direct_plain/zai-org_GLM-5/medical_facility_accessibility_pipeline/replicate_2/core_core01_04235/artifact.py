"""
Medical Facility Accessibility Pipeline

Format medical facility data, geocode facility addresses, compute distance
to public transport and residential zones, and save an enriched accessibility dataset.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Data directory mounted into containers
DATA_DIR = '/tmp/medical/data'
CONTAINER_DATA_PATH = '/data'

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    default_args=default_args,
    description='Format medical facility data, geocode facility addresses, compute distance to public transport and residential zones, and save an enriched accessibility dataset',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['urban_planning', 'medical_facility', 'geospatial', 'batch'],
) as dag:

    # Task 1: Load and modify facilities
    # Ingest and format medical facility data from CSV into structured JSON
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='medical-facility/load-modify:latest',
        command=[
            '--dataset_id', '2',
            '--table_name', 'JOT_',
            '--input', f'{CONTAINER_DATA_PATH}/facilities.csv',
            '--output', f'{CONTAINER_DATA_PATH}/table_data_2.json',
        ],
        volumes=[f'{DATA_DIR}:{CONTAINER_DATA_PATH}'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 2: Geocode facilities
    # Geocode facility addresses using the HERE Maps API
    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='medical-facility/geocode:latest',
        command=[
            '--dataset_id', '2',
            '--column_name', 'address',
            '--reconciliator_id', 'geocodingHere',
            '--input', f'{CONTAINER_DATA_PATH}/table_data_2.json',
            '--output', f'{CONTAINER_DATA_PATH}/reconciled_table_2.json',
        ],
        volumes=[f'{DATA_DIR}:{CONTAINER_DATA_PATH}'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        environment={
            'HERE_API_KEY': '{{ var.value.HERE_API_KEY }}',
        },
    )

    # Task 3: Calculate distance to public transport
    # Compute distance from facilities to the nearest public transport stops
    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='medical-facility/distance-calc:latest',
        command=[
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'public_transport',
            '--output_column', 'distance_to_pt',
            '--input', f'{CONTAINER_DATA_PATH}/reconciled_table_2.json',
            '--side-input', f'{CONTAINER_DATA_PATH}/transport_stops.geojson',
            '--output', f'{CONTAINER_DATA_PATH}/distance_pt_2.json',
        ],
        volumes=[f'{DATA_DIR}:{CONTAINER_DATA_PATH}'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 4: Calculate distance to residential zones
    # Compute distance from facilities to residential areas
    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='medical-facility/distance-calc:latest',
        command=[
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'residential',
            '--output_column', 'distance_to_residential',
            '--input', f'{CONTAINER_DATA_PATH}/distance_pt_2.json',
            '--side-input', f'{CONTAINER_DATA_PATH}/residential_areas.geojson',
            '--output', f'{CONTAINER_DATA_PATH}/column_extended_2.json',
        ],
        volumes=[f'{DATA_DIR}:{CONTAINER_DATA_PATH}'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 5: Save accessibility data
    # Save the final enriched accessibility dataset
    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='medical-facility/save:latest',
        command=[
            '--input', f'{CONTAINER_DATA_PATH}/column_extended_2.json',
            '--output', f'{CONTAINER_DATA_PATH}/enriched_data_2.csv',
        ],
        volumes=[f'{DATA_DIR}:{CONTAINER_DATA_PATH}'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Define linear pipeline dependencies
    (
        load_and_modify_facilities
        >> geocode_facilities
        >> calc_distance_public_transport
        >> calc_distance_residential
        >> save_accessibility_data
    )