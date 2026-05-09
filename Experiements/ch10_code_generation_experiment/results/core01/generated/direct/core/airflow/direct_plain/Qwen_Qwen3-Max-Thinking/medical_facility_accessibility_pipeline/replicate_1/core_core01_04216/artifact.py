from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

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

    load_and_modify_facilities = DockerOperator(
        task_id='load_and_modify_facilities',
        image='medical-facility-processor:latest',
        command=[
            'python', 'load_and_modify.py',
            '--input', '/data/facilities.csv',
            '--output', '/data/table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_'
        ],
        mounts=[
            {
                'source': '/tmp/medical/data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mount_tmp_dir=False,
    )

    geocode_facilities = DockerOperator(
        task_id='geocode_facilities',
        image='medical-facility-processor:latest',
        command=[
            'python', 'geocode.py',
            '--input', '/data/table_data_2.json',
            '--output', '/data/reconciled_table_2.json',
            '--dataset_id', '2',
            '--column_name', 'address',
            '--reconciliator_id', 'geocodingHere'
        ],
        mounts=[
            {
                'source': '/tmp/medical/data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        environment={
            'HERE_API_KEY': '{{ var.value.HERE_API_KEY }}'
        },
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mount_tmp_dir=False,
    )

    calc_distance_public_transport = DockerOperator(
        task_id='calc_distance_public_transport',
        image='medical-facility-processor:latest',
        command=[
            'python', 'distance_calculator.py',
            '--input', '/data/reconciled_table_2.json',
            '--geojson', '/data/transport_stops.geojson',
            '--output', '/data/distance_pt_2.json',
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'public_transport',
            '--output_column', 'distance_to_pt'
        ],
        mounts=[
            {
                'source': '/tmp/medical/data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mount_tmp_dir=False,
    )

    calc_distance_residential = DockerOperator(
        task_id='calc_distance_residential',
        image='medical-facility-processor:latest',
        command=[
            'python', 'distance_calculator.py',
            '--input', '/data/distance_pt_2.json',
            '--geojson', '/data/residential_areas.geojson',
            '--output', '/data/column_extended_2.json',
            '--extender_id', 'spatialDistanceCalculator',
            '--target_layer', 'residential',
            '--output_column', 'distance_to_residential'
        ],
        mounts=[
            {
                'source': '/tmp/medical/data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mount_tmp_dir=False,
    )

    save_accessibility_data = DockerOperator(
        task_id='save_accessibility_data',
        image='medical-facility-processor:latest',
        command=[
            'python', 'save_enriched.py',
            '--input', '/data/column_extended_2.json',
            '--output', '/data/enriched_data_2.csv'
        ],
        mounts=[
            {
                'source': '/tmp/medical/data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mount_tmp_dir=False,
    )

    load_and_modify_facilities >> geocode_facilities >> calc_distance_public_transport >> calc_distance_residential >> save_accessibility_data