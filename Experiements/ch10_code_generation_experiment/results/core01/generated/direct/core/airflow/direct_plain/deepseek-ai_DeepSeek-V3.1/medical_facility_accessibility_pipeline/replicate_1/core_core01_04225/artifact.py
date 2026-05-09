from airflow import DAG
from airflow.operators.docker import DockerOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'medical_facility_accessibility_v1',
    default_args=default_args,
    description='Medical facility accessibility geospatial enrichment pipeline',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['urban_planning'],
) as dag:

    # File sensors for input files
    wait_for_facilities_csv = FileSensor(
        task_id='wait_for_facilities_csv',
        filepath='/tmp/medical/data/facilities.csv',
        mode='poke',
        timeout=300,
        poke_interval=30,
    )

    wait_for_transport_geojson = FileSensor(
        task_id='wait_for_transport_geojson',
        filepath='/tmp/medical/data/transport_stops.geojson',
        mode='poke',
        timeout=300,
        poke_interval=30,
    )

    wait_for_residential_geojson = FileSensor(
        task_id='wait_for_residential_geojson',
        filepath='/tmp/medical/data/residential_areas.geojson',
        mode='poke',
        timeout=300,
        poke_interval=30,
    )

    # Pipeline tasks
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='unknown_processing_image:latest',  # Replace with actual image
        command=[
            'process',
            '--input', '/data/input/facilities.csv',
            '--output', '/data/output/table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_'
        ],
        environment={},
        volumes=[
            '/tmp/medical/data:/data/input',
            '/tmp/medical/data:/data/output'
        ],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='unknown_geocoding_image:latest',  # Replace with actual image
        command=[
            'geocode',
            '--input', '/data/input/table_data_2.json',
            '--output', '/data/output/reconciled_table_2.json',
            '--dataset_id', '2',
            '--column_name', 'address',
            '--reconciliator_id', 'geocodingHere'
        ],
        environment={
            'HERE_API_KEY': 'your_here_api_key_here'  # Set via Airflow connection/variable
        },
        volumes=[
            '/tmp/medical/data:/data/input',
            '/tmp/medical/data:/data/output'
        ],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='unknown_spatial_image:latest',  # Replace with actual image
        command=[
            'calculate-distance',
            '--input', '/data/input/reconciled_table_2.json',
            '--geojson', '/data/input/transport_stops.geojson',
            '--output', '/data/output/distance_pt_2.json',
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'public_transport',
            '--output_column', 'distance_to_pt'
        ],
        environment={},
        volumes=[
            '/tmp/medical/data:/data/input',
            '/tmp/medical/data:/data/output'
        ],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='unknown_spatial_image:latest',  # Replace with actual image
        command=[
            'calculate-distance',
            '--input', '/data/input/distance_pt_2.json',
            '--geojson', '/data/input/residential_areas.geojson',
            '--output', '/data/output/column_extended_2.json'
        ],
        environment={},
        volumes=[
            '/tmp/medical/data:/data/input',
            '/tmp/medical/data:/data/output'
        ],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='unknown_export_image:latest',  # Replace with actual image
        command=[
            'export',
            '--input', '/data/input/column_extended_2.json',
            '--output', '/data/output/enriched_data_2.csv'
        ],
        environment={},
        volumes=[
            '/tmp/medical/data:/data/input',
            '/tmp/medical/data:/data/output'
        ],
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Define task dependencies
    [
        wait_for_facilities_csv,
        wait_for_transport_geojson,
        wait_for_residential_geojson
    ] >> load_and_modify_facilities

    load_and_modify_facilities >> geocode_facilities
    geocode_facilities >> calc_distance_public_transport
    calc_distance_public_transport >> calc_distance_residential
    calc_distance_residential >> save_accessibility_data