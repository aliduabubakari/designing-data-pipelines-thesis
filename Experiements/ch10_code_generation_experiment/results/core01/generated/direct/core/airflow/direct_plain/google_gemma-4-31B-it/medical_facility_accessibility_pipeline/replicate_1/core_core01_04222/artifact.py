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
    name='medical_facility_accessibility_v1',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=['urban_planning', 'geospatial'],
) as dag:

    # 1. load_and_modify_facilities
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image=DOCKER_IMAGE,
        command=f"python process.py --step load --dataset_id 2 --table_name JOT_ --input {WORKSPACE_PATH}/facilities.csv --output {WORKSPACE_PATH}/table_data_2.json",
        mounts=[f"{WORKSPACE_PATH}:{WORKSPACE_PATH}:rw"],
        network_mode='bridge',
        auto_remove=True,
    )

    # 2. geocode_facilities
    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image=DOCKER_IMAGE,
        command=f"python process.py --step geocode --dataset_id 2 --column_name address --reconciliator_id geocodingHere --input {WORKSPACE_PATH}/table_data_2.json --output {WORKSPACE_PATH}/reconciled_table_2.json",
        mounts=[f"{WORKSPACE_PATH}:{WORKSPACE_PATH}:rw"],
        network_mode='bridge',
        auto_remove=True,
        # Note: HERE Maps API authentication would typically be passed via env vars
        environment={'HERE_API_KEY': 'placeholder_api_key'},
    )

    # 3. calc_distance_public_transport
    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image=DOCKER_IMAGE,
        command=f"python process.py --step spatial_dist --extender_id spatialDistanceCalculator --target_layer public_transport --output_column distance_to_pt --input {WORKSPACE_PATH}/reconciled_table_2.json --layer {WORKSPACE_PATH}/transport_stops.geojson --output {WORKSPACE_PATH}/distance_pt_2.json",
        mounts=[f"{WORKSPACE_PATH}:{WORKSPACE_PATH}:rw"],
        network_mode='bridge',
        auto_remove=True,
    )

    # 4. calc_distance_residential
    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image=DOCKER_IMAGE,
        command=f"python process.py --step spatial_dist --target_layer residential --input {WORKSPACE_PATH}/distance_pt_2.json --layer {WORKSPACE_PATH}/residential_areas.geojson --output {WORKSPACE_PATH}/column_extended_2.json",
        mounts=[f"{WORKSPACE_PATH}:{WORKSPACE_PATH}:rw"],
        network_mode='bridge',
        auto_remove=True,
    )

    # 5. save_accessibility_data
    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image=DOCKER_IMAGE,
        command=f"python process.py --step save --input {WORKSPACE_PATH}/column_extended_2.json --output {WORKSPACE_PATH}/enriched_data_2.csv",
        mounts=[f"{WORKSPACE_PATH}:{WORKSPACE_PATH}:rw"],
        network_mode='bridge',
        auto_remove=True,
    )

    # Define the linear topology
    load_and_modify_facilities >> geocode_facilities >> calc_distance_public_transport >> calc_distance_residential >> save_accessibility_data