from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'environmental_monitoring',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'environmental_monitoring_network_v1',
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context, then compute environmental risk scores',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=['environmental_monitoring'],
) as dag:

    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='environmental-pipeline:latest',
        command=[
            'python', 'load_and_modify_stations.py',
            '--input', '/data/stations.csv',
            '--output', '/data/table_data_2.json',
            '--dataset_id', '2',
            '--date_column', 'installation_date',
            '--table_name', 'JOT_'
        ],
        mounts=[
            {
                'type': 'bind',
                'source': '/workspace/station-data',
                'target': '/data'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        environment={},
    )

    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='environmental-pipeline:latest',
        command=[
            'python', 'geocode_stations.py',
            '--input', '/data/table_data_2.json',
            '--output', '/data/reconciled_table_2.json',
            '--column_name', 'location',
            '--reconciliator_id', 'geocodingHere',
            '--dataset_id', '2'
        ],
        mounts=[
            {
                'type': 'bind',
                'source': '/workspace/station-data',
                'target': '/data'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        environment={},
    )

    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='environmental-pipeline:latest',
        command=[
            'python', 'fetch_historical_weather.py',
            '--input', '/data/reconciled_table_2.json',
            '--output', '/data/open_meteo_2.json'
        ],
        mounts=[
            {
                'type': 'bind',
                'source': '/workspace/station-data',
                'target': '/data'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        environment={},
    )

    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='environmental-pipeline:latest',
        command=[
            'python', 'classify_land_use.py',
            '--input', '/data/open_meteo_2.json',
            '--output', '/data/land_use_2.json'
        ],
        mounts=[
            {
                'type': 'bind',
                'source': '/workspace/station-data',
                'target': '/data'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        environment={},
    )

    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='environmental-pipeline:latest',
        command=[
            'python', 'fetch_population_density.py',
            '--input', '/data/land_use_2.json',
            '--output', '/data/pop_density_2.json'
        ],
        mounts=[
            {
                'type': 'bind',
                'source': '/workspace/station-data',
                'target': '/data'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        environment={},
    )

    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='environmental-pipeline:latest',
        command=[
            'python', 'calculate_risk_score.py',
            '--input', '/data/pop_density_2.json',
            '--output', '/data/column_extended_2.json'
        ],
        mounts=[
            {
                'type': 'bind',
                'source': '/workspace/station-data',
                'target': '/data'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        environment={},
    )

    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='environmental-pipeline:latest',
        command=[
            'python', 'save_environmental_dataset.py',
            '--input', '/data/column_extended_2.json',
            '--output', '/data/enriched_data_2.csv'
        ],
        mounts=[
            {
                'type': 'bind',
                'source': '/workspace/station-data',
                'target': '/data'
            }
        ],
        network_mode='bridge',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        environment={},
    )

    load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> classify_land_use >> fetch_population_density >> calculate_risk_score >> save_environmental_dataset