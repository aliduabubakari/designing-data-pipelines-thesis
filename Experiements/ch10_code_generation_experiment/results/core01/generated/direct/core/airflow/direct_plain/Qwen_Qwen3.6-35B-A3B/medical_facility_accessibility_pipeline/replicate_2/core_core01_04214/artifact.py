from airflow import DAG
from datetime import datetime, timedelta
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='medical_facility_accessibility_pipeline',
    default_args=default_args,
    description='Format medical facility data, geocode addresses, compute distances, and save enriched dataset.',
    schedule_interval=None,  # Unknown schedule; set to None for batch/manual execution
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=['urban_planning', 'batch', 'geospatial'],
) as dag:

    load_task = DockerOperator(
        task_id='load_and_modify_facilities',
        image='medical-facility-loader:latest',
        command=[
            'python', 'load_facilities.py',
            '--input', '/data/facilities.csv',
            '--output', '/data/table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_'
        ],
        volumes={'/tmp/medical/data': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        network_mode='bridge',
        api_version='auto',
    )

    geocode_task = DockerOperator(
        task_id='geocode_facilities',
        image='geocoding-here:latest',
        command=[
            'python', 'geocode.py',
            '--input', '/data/table_data_2.json',
            '--output', '/data/reconciled_table_2.json',
            '--column_name', 'address',
            '--reconciliator_id', 'geocodingHere',
            '--dataset_id', '2'
        ],
        volumes={'/tmp/medical/data': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'COLUMN_NAME': 'address',
            'RECONCILIATOR_ID': 'geocodingHere',
            'DATASET_ID': '2',
            'HERE_API_KEY': 'your_here_api_key_here'  # Replace with actual secret or Airflow Variable
        },
        network_mode='bridge',
        api_version='auto',
    )

    calc_pt_task = DockerOperator(
        task_id='calc_distance_public_transport',
        image='spatial-distance-calc:latest',
        command=[
            'python', 'calc_distance.py',
            '--input', '/data/reconciled_table_2.json',
            '--geojson', '/data/transport_stops.geojson',
            '--output', '/data/distance_pt_2.json',
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'public_transport',
            '--output_column', 'distance_to_pt'
        ],
        volumes={'/tmp/medical/data': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'EXTENDER_ID': 'spatialDistanceCalculator',
            'TARGET_LAYER': 'public_transport',
            'OUTPUT_COLUMN': 'distance_to_pt'
        },
        network_mode='bridge',
        api_version='auto',
    )

    calc_res_task = DockerOperator(
        task_id='calc_distance_residential',
        image='residential-distance-calc:latest',
        command=[
            'python', 'calc_distance.py',
            '--input', '/data/distance_pt_2.json',
            '--geojson', '/data/residential_areas.geojson',
            '--output', '/data/column_extended_2.json'
        ],
        volumes={'/tmp/medical/data': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        api_version='auto',
    )

    save_task = DockerOperator(
        task_id='save_accessibility_data',
        image='data-saver:latest',
        command=[
            'python', 'save_data.py',
            '--input', '/data/column_extended_2.json',
            '--output', '/data/enriched_data_2.csv'
        ],
        volumes={'/tmp/medical/data': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        api_version='auto',
    )

    load_task >> geocode_task >> calc_pt_task >> calc_res_task >> save_task