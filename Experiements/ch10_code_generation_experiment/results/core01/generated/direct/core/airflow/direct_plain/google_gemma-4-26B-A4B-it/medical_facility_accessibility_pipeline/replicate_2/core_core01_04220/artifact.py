from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'urban_planning',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Constants for filesystem paths and images
WORKSPACE_DIR = '/tmp/medical/data'
# Assuming a generic processing image that contains the required logic
PROCESSING_IMAGE = 'medical-facility-processor:latest'

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    default_args=default_args,
    description='Geospatial enrichment chain for medical facility accessibility',
    schedule_interval=None,
    catchup=False,
    tags=['urban_planning', 'geospatial'],
) as dag:

    start_pipeline = EmptyOperator(task_id='start_pipeline')

    # 1. load_and_modify_facilities
    # Ingest and format medical facility data from CSV into structured JSON.
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image=PROCESSING_IMAGE,
        command='python process.py --mode load --dataset_id 2 --table_name JOT_ --input facilities.csv --output table_data_2.json',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        environment={
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        auto_remove=True
    )

    # 2. geocode_facilities
    # Geocode facility addresses using the HERE Maps API.
    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image=PROCESSING_IMAGE,
        command='python process.py --mode geocode --dataset_id 2 --column_name address --reconciliator_id geocodingHere --input table_data_2.json --output reconciled_table_2.json',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        environment={
            'HERE_MAPS_API_KEY': 'REDACTED_API_KEY'  # Placeholder for actual secret management
        },
        auto_remove=True
    )

    # 3. calc_distance_public_transport
    # Compute distance from facilities to the nearest public transport stops.
    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image=PROCESSING_IMAGE,
        command='python process.py --mode spatial --extender_id spatialDistanceCalculator --target_layer public_transport --output_column distance_to_pt --input reconciled_table_2.json --spatial_input transport_stops.geojson --output distance_pt_2.json',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True
    )

    # 4. calc_distance_residential
    # Compute distance from facilities to residential zones.
    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image=PROCESSING_IMAGE,
        command='python process.py --mode spatial --target_layer residential --input distance_pt_2.json --spatial_input residential_areas.geojson --output column_extended_2.json',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True
    )

    # 5. save_accessibility_data
    # Save the final enriched accessibility dataset.
    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image=PROCESSING_IMAGE,
        command='python process.py --mode save --input column_extended_2.json --output enriched_data_2.csv',
        mounts=[
            {'Source': WORKSPACE_DIR, 'Target': WORKSPACE_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True
    )

    end_pipeline = EmptyOperator(task_id='end_pipeline')

    # Explicit Dependencies
    start_pipeline >> load_and_modify_facilities >> geocode_facilities >> calc_distance_public_transport >> calc_distance_residential >> save_accessibility_data >> end_pipeline