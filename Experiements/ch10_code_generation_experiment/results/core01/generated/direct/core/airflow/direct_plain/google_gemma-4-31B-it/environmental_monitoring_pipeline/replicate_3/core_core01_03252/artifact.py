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

# Define the DAG
with DAG(
    dag_id='environmental_monitoring_pipeline',
    name='environmental_monitoring_network_v1',
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context',
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:

    # Common configuration for Docker containers
    # Since specific images are not provided, placeholders are used.
    # Mounts are assumed to be a shared workspace for the data artifacts.
    DOCKER_WORKSPACE_MOUNT = '/opt/airflow/data'
    DOCKER_IMAGE_BASE = 'env_monitoring_tool'

    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image=f'{DOCKER_IMAGE_BASE}:latest',
        command='python process_stations.py',
        environment={
            'dataset_id': '2',
            'date_column': 'installation_date',
            'table_name': 'JOT_',
            'input_file': 'stations.csv',
            'output_file': 'table_data_2.json'
        },
        mounts=[DOCKER_WORKSPACE_MOUNT],
        network_mode='bridge',
        auto_remove=True
    )

    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image=f'{DOCKER_IMAGE_BASE}:latest',
        command='python geocode.py',
        environment={
            'column_name': 'location',
            'reconciliator_id': 'geocodingHere',
            'dataset_id': '2',
            'input_file': 'table_data_2.json',
            'output_file': 'reconciled_table_2.json'
        },
        mounts=[DOCKER_WORKSPACE_MOUNT],
        network_mode='bridge',
        auto_remove=True
    )

    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image=f'{DOCKER_IMAGE_BASE}:latest',
        command='python fetch_weather.py',
        environment={
            'input_file': 'reconciled_table_2.json',
            'output_file': 'open_meteo_2.json'
        },
        mounts=[DOCKER_WORKSPACE_MOUNT],
        network_mode='bridge',
        auto_remove=True
    )

    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image=f'{DOCKER_IMAGE_BASE}:latest',
        command='python classify_land.py',
        environment={
            'input_file': 'open_meteo_2.json',
            'output_file': 'land_use_2.json'
        },
        mounts=[DOCKER_WORKSPACE_MOUNT],
        network_mode='bridge',
        auto_remove=True
    )

    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image=f'{DOCKER_IMAGE_BASE}:latest',
        command='python fetch_pop_density.py',
        environment={
            'input_file': 'land_use_2.json',
            'output_file': 'pop_density_2.json'
        },
        mounts=[DOCKER_WORKSPACE_MOUNT],
        network_mode='bridge',
        auto_remove=True
    )

    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image=f'{DOCKER_IMAGE_BASE}:latest',
        command='python calculate_risk.py',
        environment={
            'input_file': 'pop_density_2.json',
            'output_file': 'column_extended_2.json'
        },
        mounts=[DOCKER_WORKSPACE_MOUNT],
        network_mode='bridge',
        auto_remove=True
    )

    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image=f'{DOCKER_IMAGE_BASE}:latest',
        command='python save_dataset.py',
        environment={
            'input_file': 'column_extended_2.json',
            'output_file': 'enriched_data_2.csv'
        },
        mounts=[DOCKER_WORKSPACE_MOUNT],
        network_mode='bridge',
        auto_remove=True
    )

    # Define the linear dependency chain
    load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> \
    classify_land_use >> fetch_population_density >> calculate_risk_score >> \
    save_environmental_dataset