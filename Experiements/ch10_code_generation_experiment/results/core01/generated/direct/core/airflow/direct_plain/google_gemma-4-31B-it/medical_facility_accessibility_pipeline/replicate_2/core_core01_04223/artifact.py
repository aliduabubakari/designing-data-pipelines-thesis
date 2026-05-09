from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Constants for the pipeline
WORKSPACE_PATH = '/tmp/medical/data'
DOCKER_IMAGE = 'medical-facility-processor:latest'  # Assumed image name for the container_run mechanism

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    default_args=default_args,
    description='medical_facility_accessibility_v1 - Geospatial enrichment for medical facility accessibility',
    schedule_interval=None,
    catchup=False,
    tags=['urban_planning', 'geospatial'],
) as dag:

    # Step 1: Load and modify facilities
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image=DOCKER_IMAGE,
        command='python process.py --action load --dataset_id 2 --table_name JOT_',
        mounts=[{'source': WORKSPACE_PATH, 'target': '/data', 'type': 'bind'}],
        network_mode='bridge',
        environment={
            'INPUT_FILE': 'facilities.csv',
            'OUTPUT_FILE': 'table_data_2.json',
            'DATA_DIR': '/data'
        }
    )

    # Step 2: Geocode facilities
    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image=DOCKER_IMAGE,
        command='python process.py --action geocode --dataset_id 2 --column_name address --reconciliator_id geocodingHere',
        mounts=[{'source': WORKSPACE_PATH, 'target': '/data', 'type': 'bind'}],
        network_mode='bridge',
        environment={
            'INPUT_FILE': 'table_data_2.json',
            'OUTPUT_FILE': 'reconciled_table_2.json',
            'DATA_DIR': '/data',
            'HERE_API_KEY': '{{ var.value.here_api_key }}'  # Using Airflow Variable for API Key
        }
    )

    # Step 3: Calculate distance to public transport
    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image=DOCKER_IMAGE,
        command='python process.py --action spatial_dist --extender_id spatialDistanceCalculator --target_layer public_transport --output_column distance_to_pt',
        mounts=[{'source': WORKSPACE_PATH, 'target': '/data', 'type': 'bind'}],
        network_mode='bridge',
        environment={
            'INPUT_FILE': 'reconciled_table_2.json',
            'GEOJSON_FILE': 'transport_stops.geojson',
            'OUTPUT_FILE': 'distance_pt_2.json',
            'DATA_DIR': '/data'
        }
    )

    # Step 4: Calculate distance to residential zones
    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image=DOCKER_IMAGE,
        command='python process.py --action spatial_dist --target_layer residential',
        mounts=[{'source': WORKSPACE_PATH, 'target': '/data', 'type': 'bind'}],
        network_mode='bridge',
        environment={
            'INPUT_FILE': 'distance_pt_2.json',
            'GEOJSON_FILE': 'residential_areas.geojson',
            'OUTPUT_FILE': 'column_extended_2.json',
            'DATA_DIR': '/data'
        }
    )

    # Step 5: Save accessibility data
    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image=DOCKER_IMAGE,
        command='python process.py --action save',
        mounts=[{'source': WORKSPACE_PATH, 'target': '/data', 'type': 'bind'}],
        network_mode='bridge',
        environment={
            'INPUT_FILE': 'column_extended_2.json',
            'OUTPUT_FILE': 'enriched_data_2.csv',
            'DATA_DIR': '/data'
        }
    )

    # Define the linear topology
    load_and_modify_facilities >> geocode_facilities >> calc_distance_public_transport >> calc_distance_residential >> save_accessibility_data