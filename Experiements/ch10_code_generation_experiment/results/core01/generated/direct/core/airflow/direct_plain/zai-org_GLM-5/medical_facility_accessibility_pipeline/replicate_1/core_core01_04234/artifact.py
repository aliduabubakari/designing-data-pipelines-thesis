"""
Medical Facility Accessibility Pipeline

Pipeline ID: medical_facility_accessibility_pipeline
Purpose: Format medical facility data, geocode facility addresses, compute distance
         to public transport and residential zones, and save an enriched accessibility dataset.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.models import Variable

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

DATA_VOLUME_PATH = '/tmp/medical/data'
CONTAINER_DATA_PATH = '/data'

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    default_args=default_args,
    description='Format medical facility data, geocode facility addresses, compute distance to public transport and residential zones, and save an enriched accessibility dataset.',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['urban_planning', 'geospatial', 'medical_facilities'],
) as dag:

    # Task 1: Load and modify facilities
    # Ingest and format medical facility data from CSV into structured JSON
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='medical-facility-processor:latest',
        command=[
            '--input', f'{CONTAINER_DATA_PATH}/facilities.csv',
            '--output', f'{CONTAINER_DATA_PATH}/table_data_2.json',
            '--dataset-id', '2',
            '--table-name', 'JOT_',
        ],
        volumes=[f'{DATA_VOLUME_PATH}:{CONTAINER_DATA_PATH}'],
        working_dir=CONTAINER_DATA_PATH,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Task 2: Geocode facilities
    # Geocode facility addresses using the HERE Maps API
    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='geocoding-here:latest',
        command=[
            '--input', f'{CONTAINER_DATA_PATH}/table_data_2.json',
            '--output', f'{CONTAINER_DATA_PATH}/reconciled_table_2.json',
            '--dataset-id', '2',
            '--column-name', 'address',
            '--reconciliator-id', 'geocodingHere',
        ],
        environment={
            'HERE_API_KEY': Variable.get('here_api_key', default_var=''),
            'HERE_APP_ID': Variable.get('here_app_id', default_var=''),
            'HERE_APP_CODE': Variable.get('here_app_code', default_var=''),
        },
        volumes=[f'{DATA_VOLUME_PATH}:{CONTAINER_DATA_PATH}'],
        working_dir=CONTAINER_DATA_PATH,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Task 3: Calculate distance to public transport
    # Compute distance from facilities to the nearest public transport stops
    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='spatial-distance-calculator:latest',
        command=[
            '--input', f'{CONTAINER_DATA_PATH}/reconciled_table_2.json',
            '--side-input', f'{CONTAINER_DATA_PATH}/transport_stops.geojson',
            '--output', f'{CONTAINER_DATA_PATH}/distance_pt_2.json',
            '--extender-id', 'spatialDistanceCalculator',
            '--target-layer', 'public_transport',
            '--output-column', 'distance_to_pt',
        ],
        volumes=[f'{DATA_VOLUME_PATH}:{CONTAINER_DATA_PATH}'],
        working_dir=CONTAINER_DATA_PATH,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Task 4: Calculate distance to residential zones
    # Compute distance from facilities to residential zones
    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='spatial-distance-calculator:latest',
        command=[
            '--input', f'{CONTAINER_DATA_PATH}/distance_pt_2.json',
            '--side-input', f'{CONTAINER_DATA_PATH}/residential_areas.geojson',
            '--output', f'{CONTAINER_DATA_PATH}/column_extended_2.json',
            '--extender-id', 'spatialDistanceCalculator',
            '--target-layer', 'residential',
            '--output-column', 'distance_to_residential',
        ],
        volumes=[f'{DATA_VOLUME_PATH}:{CONTAINER_DATA_PATH}'],
        working_dir=CONTAINER_DATA_PATH,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Task 5: Save accessibility data
    # Save the final enriched accessibility dataset
    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='data-exporter:latest',
        command=[
            '--input', f'{CONTAINER_DATA_PATH}/column_extended_2.json',
            '--output', f'{CONTAINER_DATA_PATH}/enriched_data_2.csv',
        ],
        volumes=[f'{DATA_VOLUME_PATH}:{CONTAINER_DATA_PATH}'],
        working_dir=CONTAINER_DATA_PATH,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        mount_tmp_dir=False,
    )

    # Define explicit dependencies (linear topology)
    (
        load_and_modify_facilities
        >> geocode_facilities
        >> calc_distance_public_transport
        >> calc_distance_residential
        >> save_accessibility_data
    )