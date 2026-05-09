from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'urban_planning',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Constants for filesystem and environment
WORKSPACE_DIR = '/tmp/medical/data'
DOCKER_IMAGE = 'medical-facility-processor:latest'  # Assumed image name based on context

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    default_args=default_args,
    description='Geospatial enrichment chain for medical facility accessibility',
    schedule_interval=None,
    catchup=False,
    tags=['urban_planning', 'geospatial'],
) as dag:

    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image=DOCKER_IMAGE,
        command='python run_ingestion.py --dataset_id 2 --table_name JOT_ --input facilities.csv --output table_data_2.json',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        environment={
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        network_mode='bridge'
    )

    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image=DOCKER_IMAGE,
        command='python geocode.py --dataset_id 2 --column_name address --reconciliator_id geocodingHere --input table_data_2.json --output reconciled_table_2.json',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        environment={
            'HERE_MAPS_API_KEY': 'REDACTED_API_KEY',  # Placeholder for actual secret management
            'DATASET_ID': '2',
            'COLUMN_NAME': 'address',
            'RECONCILIATOR_ID': 'geocodingHere'
        },
        network_mode='bridge'
    )

    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image=DOCKER_IMAGE,
        command='python spatial_calc.py --extender_id spatialDistanceCalculator --target_layer public_transport --output_column distance_to_pt --input reconciled_table_2.json --side_input transport_stops.geojson --output distance_pt_2.json',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        environment={
            'EXTENDER_ID': 'spatialDistanceCalculator',
            'TARGET_LAYER': 'public_transport',
            'OUTPUT_COLUMN': 'distance_to_pt'
        },
        network_mode='bridge'
    )

    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image=DOCKER_IMAGE,
        command='python spatial_calc.py --target_layer residential --input distance_pt_2.json --side_input residential_areas.geojson --output column_extended_2.json',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        environment={
            'TARGET_LAYER': 'residential'
        },
        network_mode='bridge'
    )

    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image=DOCKER_IMAGE,
        command='python save_data.py --input column_extended_2.json --output enriched_data_2.csv',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge'
    )

    # Explicit dependencies reflecting the linear topology
    load_and_modify_facilities >> geocode_facilities >> calc_distance_public_transport >> calc_distance_residential >> save_accessibility_data