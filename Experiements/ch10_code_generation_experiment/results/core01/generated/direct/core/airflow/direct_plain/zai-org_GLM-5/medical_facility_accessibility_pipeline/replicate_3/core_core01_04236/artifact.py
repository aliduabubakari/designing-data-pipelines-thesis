"""
Medical Facility Accessibility Pipeline

Pipeline ID: medical_facility_accessibility_pipeline
Purpose: Format medical facility data, geocode facility addresses, compute distance
         to public transport and residential zones, and save an enriched accessibility dataset.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.docker import DockerOperator

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Data directory mounted into containers
DATA_DIR = '/tmp/medical/data'

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    description='Medical Facility Accessibility Pipeline - Geospatial enrichment chain',
    tags=['urban_planning', 'medical_facilities', 'geospatial'],
) as dag:

    # Task 1: Load and modify facilities
    # Ingest and format medical facility data from CSV into structured JSON
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='medical-facility-etl:latest',
        command=[
            '--dataset_id', '2',
            '--table_name', 'JOT_',
            '--input', '/data/facilities.csv',
            '--output', '/data/table_data_2.json',
        ],
        mounts=[f'{DATA_DIR}:/data:rw'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 2: Geocode facilities
    # Geocode facility addresses using the HERE Maps API
    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='medical-facility-geocode:latest',
        command=[
            '--dataset_id', '2',
            '--column_name', 'address',
            '--reconciliator_id', 'geocodingHere',
            '--input', '/data/table_data_2.json',
            '--output', '/data/reconciled_table_2.json',
        ],
        environment={
            'HERE_API_KEY': '{{ var.value.HERE_API_KEY }}',
            'HERE_API_ENDPOINT': 'https://geocode.search.hereapi.com/v1/geocode',
        },
        mounts=[f'{DATA_DIR}:/data:rw'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 3: Calculate distance to public transport
    # Compute distance from facilities to the nearest public transport stops
    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='medical-facility-spatial:latest',
        command=[
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'public_transport',
            '--output_column', 'distance_to_pt',
            '--input', '/data/reconciled_table_2.json',
            '--target_geojson', '/data/transport_stops.geojson',
            '--output', '/data/distance_pt_2.json',
        ],
        mounts=[f'{DATA_DIR}:/data:rw'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 4: Calculate distance to residential areas
    # Compute distance from facilities to residential zones
    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='medical-facility-spatial:latest',
        command=[
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'residential',
            '--output_column', 'distance_to_residential',
            '--input', '/data/distance_pt_2.json',
            '--target_geojson', '/data/residential_areas.geojson',
            '--output', '/data/column_extended_2.json',
        ],
        mounts=[f'{DATA_DIR}:/data:rw'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 5: Save accessibility data
    # Save the final enriched accessibility dataset
    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='medical-facility-etl:latest',
        command=[
            '--input', '/data/column_extended_2.json',
            '--output', '/data/enriched_data_2.csv',
        ],
        mounts=[f'{DATA_DIR}:/data:rw'],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
        do_xcom_push=False,
    )

    # Define linear dependencies
    (
        load_and_modify_facilities
        >> geocode_facilities
        >> calc_distance_public_transport
        >> calc_distance_residential
        >> save_accessibility_data
    )