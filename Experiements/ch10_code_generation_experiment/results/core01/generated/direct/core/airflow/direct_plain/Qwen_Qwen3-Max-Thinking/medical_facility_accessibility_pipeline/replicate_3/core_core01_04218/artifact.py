from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
import os

default_args = {
    'owner': 'urban_planning_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'medical_facility_accessibility_v1',
    default_args=default_args,
    description='Medical Facility Accessibility Pipeline',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['urban_planning', 'geospatial'],
) as dag:

    workspace = '/tmp/medical/data'
    docker_url = 'unix://var/run/docker.sock'

    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='medical-data-processor:latest',
        command=[
            'python', 'load_and_modify.py',
            '--input', f'{workspace}/facilities.csv',
            '--output', f'{workspace}/table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_'
        ],
        docker_url=docker_url,
        network_mode='bridge',
        mounts=[
            {
                'source': workspace,
                'target': workspace,
                'type': 'bind'
            }
        ],
        mount_tmp_dir=False,
        auto_remove=True,
    )

    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='medical-data-processor:latest',
        command=[
            'python', 'geocode.py',
            '--input', f'{workspace}/table_data_2.json',
            '--output', f'{workspace}/reconciled_table_2.json',
            '--dataset_id', '2',
            '--column_name', 'address',
            '--reconciliator_id', 'geocodingHere'
        ],
        docker_url=docker_url,
        network_mode='bridge',
        mounts=[
            {
                'source': workspace,
                'target': workspace,
                'type': 'bind'
            }
        ],
        mount_tmp_dir=False,
        auto_remove=True,
        environment={
            'HERE_API_KEY': os.getenv('HERE_API_KEY', '')
        },
    )

    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='medical-data-processor:latest',
        command=[
            'python', 'distance_calculator.py',
            '--input', f'{workspace}/reconciled_table_2.json',
            '--geojson', f'{workspace}/transport_stops.geojson',
            '--output', f'{workspace}/distance_pt_2.json',
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'public_transport',
            '--output_column', 'distance_to_pt'
        ],
        docker_url=docker_url,
        network_mode='bridge',
        mounts=[
            {
                'source': workspace,
                'target': workspace,
                'type': 'bind'
            }
        ],
        mount_tmp_dir=False,
        auto_remove=True,
    )

    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='medical-data-processor:latest',
        command=[
            'python', 'distance_calculator.py',
            '--input', f'{workspace}/distance_pt_2.json',
            '--geojson', f'{workspace}/residential_areas.geojson',
            '--output', f'{workspace}/column_extended_2.json',
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'residential',
            '--output_column', 'distance_to_residential'
        ],
        docker_url=docker_url,
        network_mode='bridge',
        mounts=[
            {
                'source': workspace,
                'target': workspace,
                'type': 'bind'
            }
        ],
        mount_tmp_dir=False,
        auto_remove=True,
    )

    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='medical-data-processor:latest',
        command=[
            'python', 'save_enriched.py',
            '--input', f'{workspace}/column_extended_2.json',
            '--output', f'{workspace}/enriched_data_2.csv'
        ],
        docker_url=docker_url,
        network_mode='bridge',
        mounts=[
            {
                'source': workspace,
                'target': workspace,
                'type': 'bind'
            }
        ],
        mount_tmp_dir=False,
        auto_remove=True,
    )

    load_and_modify_facilities >> geocode_facilities >> calc_distance_public_transport >> calc_distance_residential >> save_accessibility_data