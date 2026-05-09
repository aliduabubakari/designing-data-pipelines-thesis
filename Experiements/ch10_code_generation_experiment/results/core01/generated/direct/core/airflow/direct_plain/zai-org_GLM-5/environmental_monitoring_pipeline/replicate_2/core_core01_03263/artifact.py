"""
Environmental Monitoring Network Pipeline

DAG for enriching station data with geocoding, weather, land-use,
and demographic context, then computing environmental risk scores.
"""

from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Volume mount for data files - adjust host path as needed for your environment
DATA_VOLUME_MOUNT = '/tmp/environmental_data:/data'

# Environment variables for API authentication
# Configure these in your Airflow environment or via Airflow Variables/Secrets
API_ENV_VARS = {
    'HERE_API_KEY': os.environ.get('HERE_API_KEY', ''),
    'GEOCODING_HERE_API_KEY': os.environ.get('GEOCODING_HERE_API_KEY', ''),
    'OPEN_METEO_API_KEY': os.environ.get('OPEN_METEO_API_KEY', ''),
    'GEOAPIFY_API_KEY': os.environ.get('GEOAPIFY_API_KEY', ''),
    'WORLDPOP_API_KEY': os.environ.get('WORLDPOP_API_KEY', ''),
}

with DAG(
    dag_id='environmental_monitoring_pipeline',
    default_args=default_args,
    description='Environmental Monitoring Network - Enrich station data with geocoding, weather, land-use, and demographic context',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['environmental_monitoring', 'batch', 'enrichment'],
) as dag:

    # Task 1: Load and modify stations
    # Ingests and formats station data from CSV into structured JSON
    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='environmental/load-modify-stations:latest',
        command=[
            '--input', '/data/stations.csv',
            '--output', '/data/table_data_2.json',
            '--dataset-id', '2',
            '--date-column', 'installation_date',
            '--table-name', 'JOT_'
        ],
        volumes=[DATA_VOLUME_MOUNT],
        docker_url='unix://var/run/docker.sock',
        auto_remove=True,
    )

    # Task 2: Geocode stations using HERE Geocoding API
    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='environmental/geocode-stations:latest',
        command=[
            '--input', '/data/table_data_2.json',
            '--output', '/data/reconciled_table_2.json',
            '--column-name', 'location',
            '--reconciliator-id', 'geocodingHere',
            '--dataset-id', '2'
        ],
        volumes=[DATA_VOLUME_MOUNT],
        environment=API_ENV_VARS,
        docker_url='unix://var/run/docker.sock',
        auto_remove=True,
    )

    # Task 3: Fetch historical weather data from OpenMeteo API
    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='environmental/fetch-weather:latest',
        command=[
            '--input', '/data/reconciled_table_2.json',
            '--output', '/data/open_meteo_2.json'
        ],
        volumes=[DATA_VOLUME_MOUNT],
        environment=API_ENV_VARS,
        docker_url='unix://var/run/docker.sock',
        auto_remove=True,
    )

    # Task 4: Classify land use using Geoapify API
    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='environmental/classify-land-use:latest',
        command=[
            '--input', '/data/open_meteo_2.json',
            '--output', '/data/land_use_2.json'
        ],
        volumes=[DATA_VOLUME_MOUNT],
        environment=API_ENV_VARS,
        docker_url='unix://var/run/docker.sock',
        auto_remove=True,
    )

    # Task 5: Fetch population density from WorldPop API
    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='environmental/population-density:latest',
        command=[
            '--input', '/data/land_use_2.json',
            '--output', '/data/pop_density_2.json'
        ],
        volumes=[DATA_VOLUME_MOUNT],
        environment=API_ENV_VARS,
        docker_url='unix://var/run/docker.sock',
        auto_remove=True,
    )

    # Task 6: Calculate composite environmental risk score
    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='environmental/risk-score:latest',
        command=[
            '--input', '/data/pop_density_2.json',
            '--output', '/data/column_extended_2.json'
        ],
        volumes=[DATA_VOLUME_MOUNT],
        docker_url='unix://var/run/docker.sock',
        auto_remove=True,
    )

    # Task 7: Materialize final enriched environmental dataset
    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='environmental/save-dataset:latest',
        command=[
            '--input', '/data/column_extended_2.json',
            '--output', '/data/enriched_data_2.csv'
        ],
        volumes=[DATA_VOLUME_MOUNT],
        docker_url='unix://var/run/docker.sock',
        auto_remove=True,
    )

    # Define linear dependencies
    (
        load_and_modify_stations
        >> geocode_stations
        >> fetch_historical_weather
        >> classify_land_use
        >> fetch_population_density
        >> calculate_risk_score
        >> save_environmental_dataset
    )