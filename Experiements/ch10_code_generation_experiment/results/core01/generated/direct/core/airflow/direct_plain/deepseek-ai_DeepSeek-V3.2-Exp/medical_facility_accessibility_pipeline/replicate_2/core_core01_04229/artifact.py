from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='medical_facility_accessibility_v1',
    default_args=default_args,
    description='Format medical facility data, geocode addresses, compute distances, and save enriched dataset.',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['urban_planning', 'batch', 'geospatial'],
) as dag:

    # Sensors for input files
    wait_for_facilities_csv = FileSensor(
        task_id='wait_for_facilities_csv',
        filepath='/tmp/medical/data/facilities.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    wait_for_transport_stops = FileSensor(
        task_id='wait_for_transport_stops',
        filepath='/tmp/medical/data/transport_stops.geojson',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    wait_for_residential_areas = FileSensor(
        task_id='wait_for_residential_areas',
        filepath='/tmp/medical/data/residential_areas.geojson',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 1: load_and_modify_facilities
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='<your_image_for_data_formatting>',  # Replace with appropriate container image
        api_version='auto',
        auto_remove=True,
        command=[
            'process_facilities',
            '--input', '/tmp/medical/data/facilities.csv',
            '--output', '/tmp/medical/data/table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_',
        ],
        environment={
            # Add any required environment variables here
        },
        volumes=[
            '/tmp/medical/data:/tmp/medical/data',
        ],
        network_mode='bridge',
        retries=1,
    )

    # Step 2: geocode_facilities
    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='<your_image_for_geocoding>',  # Replace with appropriate container image
        api_version='auto',
        auto_remove=True,
        command=[
            'geocode',
            '--input', '/tmp/medical/data/table_data_2.json',
            '--output', '/tmp/medical/data/reconciled_table_2.json',
            '--dataset_id', '2',
            '--column_name', 'address',
            '--reconciliator_id', 'geocodingHere',
        ],
        environment={
            'HERE_API_KEY': '{{ var.value.get("here_api_key", "") }}',  # Store API key in Airflow Variables
        },
        volumes=[
            '/tmp/medical/data:/tmp/medical/data',
        ],
        network_mode='bridge',
        retries=1,
    )

    # Step 3: calc_distance_public_transport
    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='<your_image_for_spatial_calculation>',  # Replace with appropriate container image
        api_version='auto',
        auto_remove=True,
        command=[
            'calculate_distance',
            '--input', '/tmp/medical/data/reconciled_table_2.json',
            '--side_input', '/tmp/medical/data/transport_stops.geojson',
            '--output', '/tmp/medical/data/distance_pt_2.json',
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'public_transport',
            '--output_column', 'distance_to_pt',
        ],
        environment={
            # Add any required environment variables here
        },
        volumes=[
            '/tmp/medical/data:/tmp/medical/data',
        ],
        network_mode='bridge',
        retries=1,
    )

    # Step 4: calc_distance_residential
    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='<your_image_for_spatial_calculation>',  # Replace with appropriate container image
        api_version='auto',
        auto_remove=True,
        command=[
            'calculate_distance',
            '--input', '/tmp/medical/data/distance_pt_2.json',
            '--side_input', '/tmp/medical/data/residential_areas.geojson',
            '--output', '/tmp/medical/data/column_extended_2.json',
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'residential',
            '--output_column', 'distance_to_residential',
        ],
        environment={
            # Add any required environment variables here
        },
        volumes=[
            '/tmp/medical/data:/tmp/medical/data',
        ],
        network_mode='bridge',
        retries=1,
    )

    # Step 5: save_accessibility_data
    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='<your_image_for_data_export>',  # Replace with appropriate container image
        api_version='auto',
        auto_remove=True,
        command=[
            'export_data',
            '--input', '/tmp/medical/data/column_extended_2.json',
            '--output', '/tmp/medical/data/enriched_data_2.csv',
        ],
        environment={
            # Add any required environment variables here
        },
        volumes=[
            '/tmp/medical/data:/tmp/medical/data',
        ],
        network_mode='bridge',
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