from datetime import datetime
from airflow import DAG
from airflow.operators.docker_operator import DockerOperator
from airflow.sensors.filesystem import FileSensor

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'start_date': datetime(2023, 1, 1),
}

with DAG(
    'medical_facility_accessibility_v1',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['urban_planning'],
) as dag:

    # Sensors for input files
    wait_for_facilities_csv = FileSensor(
        task_id='wait_for_facilities_csv',
        filepath='/tmp/medical/data/facilities.csv',
        mode='reschedule',
    )

    wait_for_transport_stops = FileSensor(
        task_id='wait_for_transport_stops',
        filepath='/tmp/medical/data/transport_stops.geojson',
        mode='reschedule',
    )

    wait_for_residential_areas = FileSensor(
        task_id='wait_for_residential_areas',
        filepath='/tmp/medical/data/residential_areas.geojson',
        mode='reschedule',
    )

    # Pipeline tasks
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='unknown_image',  # Replace with actual image
        command=[
            '--dataset_id', '2',
            '--table_name', 'JOT_',
            '--input', '/tmp/medical/data/facilities.csv',
            '--output', '/tmp/medical/data/table_data_2.json'
        ],
        environment={
            # Add environment variables if needed
        },
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        retries=1,
    )

    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='unknown_image',  # Replace with actual image
        command=[
            '--dataset_id', '2',
            '--column_name', 'address',
            '--reconciliator_id', 'geocodingHere',
            '--input', '/tmp/medical/data/table_data_2.json',
            '--output', '/tmp/medical/data/reconciled_table_2.json'
        ],
        environment={
            # Add HERE Maps API credentials if needed
        },
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        retries=1,
    )

    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='unknown_image',  # Replace with actual image
        command=[
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'public_transport',
            '--output_column', 'distance_to_pt',
            '--input', '/tmp/medical/data/reconciled_table_2.json',
            '--geojson', '/tmp/medical/data/transport_stops.geojson',
            '--output', '/tmp/medical/data/distance_pt_2.json'
        ],
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        retries=1,
    )

    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='unknown_image',  # Replace with actual image
        command=[
            '--input', '/tmp/medical/data/distance_pt_2.json',
            '--geojson', '/tmp/medical/data/residential_areas.geojson',
            '--output', '/tmp/medical/data/column_extended_2.json'
        ],
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        retries=1,
    )

    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='unknown_image',  # Replace with actual image
        command=[
            '--input', '/tmp/medical/data/column_extended_2.json',
            '--output', '/tmp/medical/data/enriched_data_2.csv'
        ],
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        retries=1,
    )

    # Define dependencies
    [
        wait_for_facilities_csv,
        wait_for_transport_stops,
        wait_for_residential_areas
    ] >> load_and_modify_facilities

    load_and_modify_facilities >> geocode_facilities
    geocode_facilities >> calc_distance_public_transport
    calc_distance_public_transport >> calc_distance_residential
    calc_distance_residential >> save_accessibility_data