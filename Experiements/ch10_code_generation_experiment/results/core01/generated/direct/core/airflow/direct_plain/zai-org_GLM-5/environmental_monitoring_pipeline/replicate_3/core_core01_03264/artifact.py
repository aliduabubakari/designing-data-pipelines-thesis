"""
Environmental Monitoring Network Pipeline

Pipeline ID: environmental_monitoring_pipeline
Purpose: Enrich station data with geocoding, weather, land-use, and demographic context,
         then compute environmental risk scores and save a final dataset.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.docker import DockerOperator

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Configuration paths - can be overridden via Airflow Variables
DATA_VOLUME_PATH = '/opt/airflow/data/environmental'
DOCKER_URL = 'unix://var/run/docker.sock'

with DAG(
    dag_id='environmental_monitoring_pipeline',
    default_args=default_args,
    description='Environmental Monitoring Network - Enrich station data with geocoding, weather, land-use, and demographic context',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=['environmental_monitoring', 'batch', 'enrichment'],
) as dag:
    
    # Common mount configuration for all container tasks
    data_mount = {
        'source': DATA_VOLUME_PATH,
        'target': '/data',
        'type': 'bind',
    }
    
    # Task 1: Load and modify stations from CSV to structured JSON
    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='environmental/load-stations:latest',
        command='--dataset_id=2 --date_column=installation_date --table_name=JOT_',
        environment={
            'INPUT_FILE': '/data/stations.csv',
            'OUTPUT_FILE': '/data/table_data_2.json',
        },
        mounts=[data_mount],
        docker_url=DOCKER_URL,
        network_mode='bridge',
    )
    
    # Task 2: Geocode station locations using HERE Geocoding API
    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='environmental/geocode-stations:latest',
        command='--column_name=location --reconciliator_id=geocodingHere --dataset_id=2',
        environment={
            'INPUT_FILE': '/data/table_data_2.json',
            'OUTPUT_FILE': '/data/reconciled_table_2.json',
            'HERE_API_KEY': '{{ var.value.get("here_api_key", "") }}',
        },
        mounts=[data_mount],
        docker_url=DOCKER_URL,
        network_mode='bridge',
    )
    
    # Task 3: Fetch historical weather data from OpenMeteo API
    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='environmental/fetch-weather:latest',
        environment={
            'INPUT_FILE': '/data/reconciled_table_2.json',
            'OUTPUT_FILE': '/data/open_meteo_2.json',
            'LAT_COLUMN': 'latitude',
            'LON_COLUMN': 'longitude',
        },
        mounts=[data_mount],
        docker_url=DOCKER_URL,
        network_mode='bridge',
    )
    
    # Task 4: Classify land use using Geoapify API
    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='environmental/classify-land-use:latest',
        environment={
            'INPUT_FILE': '/data/open_meteo_2.json',
            'OUTPUT_FILE': '/data/land_use_2.json',
            'GEOAPIFY_API_KEY': '{{ var.value.get("geoapify_api_key", "") }}',
        },
        mounts=[data_mount],
        docker_url=DOCKER_URL,
        network_mode='bridge',
    )
    
    # Task 5: Fetch population density from WorldPop API
    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='environmental/population-density:latest',
        environment={
            'INPUT_FILE': '/data/land_use_2.json',
            'OUTPUT_FILE': '/data/pop_density_2.json',
            'WORLDPOP_API_KEY': '{{ var.value.get("worldpop_api_key", "") }}',
        },
        mounts=[data_mount],
        docker_url=DOCKER_URL,
        network_mode='bridge',
    )
    
    # Task 6: Calculate composite environmental risk score
    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='environmental/risk-score:latest',
        environment={
            'INPUT_FILE': '/data/pop_density_2.json',
            'OUTPUT_FILE': '/data/column_extended_2.json',
        },
        mounts=[data_mount],
        docker_url=DOCKER_URL,
        network_mode='bridge',
    )
    
    # Task 7: Save final enriched environmental dataset to CSV
    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='environmental/save-dataset:latest',
        environment={
            'INPUT_FILE': '/data/column_extended_2.json',
            'OUTPUT_FILE': '/data/enriched_data_2.csv',
        },
        mounts=[data_mount],
        docker_url=DOCKER_URL,
        network_mode='bridge',
    )
    
    # Define linear task dependencies
    (
        load_and_modify_stations
        >> geocode_stations
        >> fetch_historical_weather
        >> classify_land_use
        >> fetch_population_density
        >> calculate_risk_score
        >> save_environmental_dataset
    )