import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.docker_operator import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.models import Variable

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
    description='Format medical facility data, geocode addresses, compute distances, and save enriched dataset',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['urban_planning', 'geospatial', 'medical_facility'],
) as dag:

    data_dir = '/tmp/medical/data'
    
    def ensure_data_dir():
        os.makedirs(data_dir, exist_ok=True)
    
    ensure_data_dir_task = PythonOperator(
        task_id='ensure_data_dir',
        python_callable=ensure_data_dir,
    )
    
    facilities_file_sensor = FileSensor(
        task_id='wait_for_facilities_csv',
        filepath=os.path.join(data_dir, 'facilities.csv'),
        poke_interval=30,
        timeout=300,
        mode='poke',
    )
    
    transport_stops_sensor = FileSensor(
        task_id='wait_for_transport_stops_geojson',
        filepath=os.path.join(data_dir, 'transport_stops.geojson'),
        poke_interval=30,
        timeout=300,
        mode='poke',
    )
    
    residential_areas_sensor = FileSensor(
        task_id='wait_for_residential_areas_geojson',
        filepath=os.path.join(data_dir, 'residential_areas.geojson'),
        poke_interval=30,
        timeout=300,
        mode='poke',
    )
    
    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='data_processing_image:latest',
        api_version='auto',
        auto_remove=True,
        command=[
            'process_facilities',
            '--input', '/data/facilities.csv',
            '--output', '/data/table_data_2.json',
            '--dataset-id', '2',
            '--table-name', 'JOT_'
        ],
        environment={
            'PYTHONPATH': '/app',
        },
        volumes=[
            f'{data_dir}:/data',
        ],
        network_mode='bridge',
        retries=1,
    )
    
    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='geocoding_image:latest',
        api_version='auto',
        auto_remove=True,
        command=[
            'geocode_addresses',
            '--input', '/data/table_data_2.json',
            '--output', '/data/reconciled_table_2.json',
            '--dataset-id', '2',
            '--column-name', 'address',
            '--reconciliator-id', 'geocodingHere'
        ],
        environment={
            'HERE_API_KEY': Variable.get('here_maps_api_key', default_var=''),
            'PYTHONPATH': '/app',
        },
        volumes=[
            f'{data_dir}:/data',
        ],
        network_mode='bridge',
        retries=1,
    )
    
    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='spatial_analysis_image:latest',
        api_version='auto',
        auto_remove=True,
        command=[
            'calculate_distances',
            '--input', '/data/reconciled_table_2.json',
            '--output', '/data/distance_pt_2.json',
            '--extender-id', 'spatialDistanceCalculator',
            '--target-layer', 'public_transport',
            '--output-column', 'distance_to_pt',
            '--reference-data', '/data/transport_stops.geojson'
        ],
        environment={
            'PYTHONPATH': '/app',
        },
        volumes=[
            f'{data_dir}:/data',
        ],
        network_mode='bridge',
        retries=1,
    )
    
    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='spatial_analysis_image:latest',
        api_version='auto',
        auto_remove=True,
        command=[
            'calculate_distances',
            '--input', '/data/distance_pt_2.json',
            '--output', '/data/column_extended_2.json',
            '--extender-id', 'spatialDistanceCalculator',
            '--target-layer', 'residential_zones',
            '--output-column', 'distance_to_residential',
            '--reference-data', '/data/residential_areas.geojson'
        ],
        environment={
            'PYTHONPATH': '/app',
        },
        volumes=[
            f'{data_dir}:/data',
        ],
        network_mode='bridge',
        retries=1,
    )
    
    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='data_export_image:latest',
        api_version='auto',
        auto_remove=True,
        command=[
            'export_to_csv',
            '--input', '/data/column_extended_2.json',
            '--output', '/data/enriched_data_2.csv'
        ],
        environment={
            'PYTHONPATH': '/app',
        },
        volumes=[
            f'{data_dir}:/data',
        ],
        network_mode='bridge',
        retries=1,
    )
    
    ensure_data_dir_task >> [facilities_file_sensor, transport_stops_sensor, residential_areas_sensor]
    
    facilities_file_sensor >> load_and_modify_facilities
    load_and_modify_facilities >> geocode_facilities
    geocode_facilities >> calc_distance_public_transport
    transport_stops_sensor >> calc_distance_public_transport
    calc_distance_public_transport >> calc_distance_residential
    residential_areas_sensor >> calc_distance_residential
    calc_distance_residential >> save_accessibility_data