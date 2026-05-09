from datetime import datetime
from airflow import DAG
from airflow.operators.docker_operator import DockerOperator
from airflow.sensors.filesystem import FileSensor

default_args = {
    'owner': 'airflow',
    'retries': 1,
}

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    default_args=default_args,
    description='Format medical facility data, geocode addresses, compute distances, and save enriched dataset',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['urban_planning'],
) as dag:

    # Sensors for input files
    wait_for_facilities_csv = FileSensor(
        task_id='wait_for_facilities_csv',
        filepath='/tmp/medical/data/facilities.csv',
        mode='poke',
        poke_interval=30,
        timeout=300,
    )

    wait_for_transport_stops = FileSensor(
        task_id='wait_for_transport_stops',
        filepath='/tmp/medical/data/transport_stops.geojson',
        mode='poke',
        poke_interval=30,
        timeout=300,
    )

    wait_for_residential_areas = FileSensor(
        task_id='wait_for_residential_areas',
        filepath='/tmp/medical/data/residential_areas.geojson',
        mode='poke',
        poke_interval=30,
        timeout=300,
    )

    # Pipeline tasks
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='unknown_container_image',  # Replace with actual image
        command='run_processing --dataset_id=2 --table_name=JOT_',
        environment={
            'INPUT_FILE': '/tmp/medical/data/facilities.csv',
            'OUTPUT_FILE': '/tmp/medical/data/table_data_2.json'
        },
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        auto_remove=True,
    )

    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='unknown_container_image',  # Replace with actual image
        command='run_geocoding --dataset_id=2 --column_name=address --reconciliator_id=geocodingHere',
        environment={
            'INPUT_FILE': '/tmp/medical/data/table_data_2.json',
            'OUTPUT_FILE': '/tmp/medical/data/reconciled_table_2.json',
            'HERE_API_KEY': '{{ var.value.get("here_api_key", "") }}'  # Assumes Airflow Variable is set
        },
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        auto_remove=True,
    )

    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='unknown_container_image',  # Replace with actual image
        command='run_distance_calc --extender_id=spatialDistanceCalculator --target_layer=public_transport --output_column=distance_to_pt',
        environment={
            'INPUT_FILE': '/tmp/medical/data/reconciled_table_2.json',
            'GEOJSON_FILE': '/tmp/medical/data/transport_stops.geojson',
            'OUTPUT_FILE': '/tmp/medical/data/distance_pt_2.json'
        },
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        auto_remove=True,
    )

    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='unknown_container_image',  # Replace with actual image
        command='run_residential_distance_calc',
        environment={
            'INPUT_FILE': '/tmp/medical/data/distance_pt_2.json',
            'GEOJSON_FILE': '/tmp/medical/data/residential_areas.geojson',
            'OUTPUT_FILE': '/tmp/medical/data/column_extended_2.json'
        },
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        auto_remove=True,
    )

    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='unknown_container_image',  # Replace with actual image
        command='run_export',
        environment={
            'INPUT_FILE': '/tmp/medical/data/column_extended_2.json',
            'OUTPUT_FILE': '/tmp/medical/data/enriched_data_2.csv'
        },
        volumes=['/tmp/medical/data:/tmp/medical/data'],
        network_mode='bridge',
        auto_remove=True,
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