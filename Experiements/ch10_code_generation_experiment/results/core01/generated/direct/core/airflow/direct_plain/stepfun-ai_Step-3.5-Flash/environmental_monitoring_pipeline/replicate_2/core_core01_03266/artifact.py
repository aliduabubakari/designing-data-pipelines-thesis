from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Shared volume mount configuration (adjust host path as needed)
HOST_DATA_DIR = '/opt/airflow/data'  # Host directory containing input/output files
CONTAINER_DATA_DIR = '/data'  # Container directory where files are mounted

with DAG(
    'environmental_monitoring_pipeline',
    default_args=default_args,
    description='Environmental Monitoring Network Pipeline',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=['environmental_monitoring'],
) as dag:

    # Step 1: load_and_modify_stations
    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='unknown-image-for-load_and_modify_stations',  # TODO: Replace with actual container image
        command=None,  # Use container's default entrypoint/command
        environment={
            'INPUT_FILE': f'{CONTAINER_DATA_DIR}/stations.csv',
            'OUTPUT_FILE': f'{CONTAINER_DATA_DIR}/table_data_2.json',
            'dataset_id': '2',
            'date_column': 'installation_date',
            'table_name': 'JOT_'
        },
        volumes=[f'{HOST_DATA_DIR}:{CONTAINER_DATA_DIR}'],
        auto_remove=True,
        retries=1,
    )

    # Step 2: geocode_stations
    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='unknown-image-for-geocode_stations',  # TODO: Replace with actual container image
        command=None,
        environment={
            'INPUT_FILE': f'{CONTAINER_DATA_DIR}/table_data_2.json',
            'OUTPUT_FILE': f'{CONTAINER_DATA_DIR}/reconciled_table_2.json',
            'column_name': 'location',
            'reconciliator_id': 'geocodingHere',
            'dataset_id': '2'
        },
        volumes=[f'{HOST_DATA_DIR}:{CONTAINER_DATA_DIR}'],
        auto_remove=True,
        retries=1,
    )

    # Step 3: fetch_historical_weather
    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='unknown-image-for-fetch_historical_weather',  # TODO: Replace with actual container image
        command=None,
        environment={
            'INPUT_FILE': f'{CONTAINER_DATA_DIR}/reconciled_table_2.json',
            'OUTPUT_FILE': f'{CONTAINER_DATA_DIR}/open_meteo_2.json'
            # Latitude/longitude column settings not specified in description
        },
        volumes=[f'{HOST_DATA_DIR}:{CONTAINER_DATA_DIR}'],
        auto_remove=True,
        retries=1,
    )

    # Step 4: classify_land_use
    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='unknown-image-for-classify_land_use',  # TODO: Replace with actual container image
        command=None,
        environment={
            'INPUT_FILE': f'{CONTAINER_DATA_DIR}/open_meteo_2.json',
            'OUTPUT_FILE': f'{CONTAINER_DATA_DIR}/land_use_2.json'
            # Spatial lookup configuration not specified in description
        },
        volumes=[f'{HOST_DATA_DIR}:{CONTAINER_DATA_DIR}'],
        auto_remove=True,
        retries=1,
    )

    # Step 5: fetch_population_density
    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='unknown-image-for-fetch_population_density',  # TODO: Replace with actual container image
        command=None,
        environment={
            'INPUT_FILE': f'{CONTAINER_DATA_DIR}/land_use_2.json',
            'OUTPUT_FILE': f'{CONTAINER_DATA_DIR}/pop_density_2.json'
        },
        volumes=[f'{HOST_DATA_DIR}:{CONTAINER_DATA_DIR}'],
        auto_remove=True,
        retries=1,
    )

    # Step 6: calculate_risk_score
    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='unknown-image-for-calculate_risk_score',  # TODO: Replace with actual container image
        command=None,
        environment={
            'INPUT_FILE': f'{CONTAINER_DATA_DIR}/pop_density_2.json',
            'OUTPUT_FILE': f'{CONTAINER_DATA_DIR}/column_extended_2.json'
            # Scoring formula not specified in description
        },
        volumes=[f'{HOST_DATA_DIR}:{CONTAINER_DATA_DIR}'],
        auto_remove=True,
        retries=1,
    )

    # Step 7: save_environmental_dataset
    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='unknown-image-for-save_environmental_dataset',  # TODO: Replace with actual container image
        command=None,
        environment={
            'INPUT_FILE': f'{CONTAINER_DATA_DIR}/column_extended_2.json',
            'OUTPUT_FILE': f'{CONTAINER_DATA_DIR}/enriched_data_2.csv'
        },
        volumes=[f'{HOST_DATA_DIR}:{CONTAINER_DATA_DIR}'],
        auto_remove=True,
        retries=1,
    )

    # Define linear dependencies
    load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> \
    classify_land_use >> fetch_population_density >> calculate_risk_score >> \
    save_environmental_dataset