from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data_engineering',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=['urban_planning', 'geospatial'],
) as dag:

    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='medical-pipeline:latest',
        command='python load_facilities.py --dataset_id 2 --table_name JOT_',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        volumes=['/tmp/medical/data:/data'],
        environment={
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_',
            'INPUT_FILE': '/data/facilities.csv',
            'OUTPUT_FILE': '/data/table_data_2.json'
        },
        retries=1,
    )

    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='medical-pipeline:latest',
        command='python geocode_facilities.py --dataset_id 2 --column_name address --reconciliator_id geocodingHere',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        volumes=['/tmp/medical/data:/data'],
        environment={
            'DATASET_ID': '2',
            'COLUMN_NAME': 'address',
            'RECONCILIATOR_ID': 'geocodingHere',
            'HERE_API_KEY': 'PLACEHOLDER_HERE_API_KEY',
            'INPUT_FILE': '/data/table_data_2.json',
            'OUTPUT_FILE': '/data/reconciled_table_2.json'
        },
        retries=1,
    )

    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='medical-pipeline:latest',
        command='python calc_distance.py --extender_id spatialDistanceCalculator --target_layer public_transport --output_column distance_to_pt',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        volumes=['/tmp/medical/data:/data'],
        environment={
            'EXTENDER_ID': 'spatialDistanceCalculator',
            'TARGET_LAYER': 'public_transport',
            'OUTPUT_COLUMN': 'distance_to_pt',
            'INPUT_FILE': '/data/reconciled_table_2.json',
            'GEOM_FILE': '/data/transport_stops.geojson',
            'OUTPUT_FILE': '/data/distance_pt_2.json'
        },
        retries=1,
    )

    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='medical-pipeline:latest',
        command='python calc_distance_residential.py --target_layer residential',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        volumes=['/tmp/medical/data:/data'],
        environment={
            'TARGET_LAYER': 'residential',
            'INPUT_FILE': '/data/distance_pt_2.json',
            'GEOM_FILE': '/data/residential_areas.geojson',
            'OUTPUT_FILE': '/data/column_extended_2.json'
        },
        retries=1,
    )

    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='medical-pipeline:latest',
        command='python save_accessibility_data.py',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        volumes=['/tmp/medical/data:/data'],
        environment={
            'INPUT_FILE': '/data/column_extended_2.json',
            'OUTPUT_FILE': '/data/enriched_data_2.csv'
        },
        retries=1,
    )

    load_and_modify_facilities >> geocode_facilities >> calc_distance_public_transport >> calc_distance_residential >> save_accessibility_data