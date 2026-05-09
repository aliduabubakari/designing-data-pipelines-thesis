"""
Environmental Monitoring Network Pipeline

Enriches station data with geocoding, weather, land-use, and demographic context,
then computes environmental risk scores and saves the final dataset.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.docker import DockerOperator

# Default arguments for all tasks
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Volume mount path for station data workspace
# Adjust this path to match your environment
STATION_DATA_PATH = "/opt/airflow/data/station-data"

with DAG(
    dag_id="environmental_monitoring_pipeline",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    description="Enrich station data with geocoding, weather, land-use, and demographic context",
    tags=["environmental_monitoring", "batch", "enrichment"],
) as dag:

    # Task 1: Load and modify stations
    # Ingests and formats station data from CSV into structured JSON
    load_and_modify_stations = DockerOperator(
        task_id="load_and_modify_stations",
        image="environmental/load-stations:latest",
        command=(
            "--input_file=/data/stations.csv "
            "--output_file=/data/table_data_2.json "
            "--dataset_id=2 "
            "--date_column=installation_date "
            "--table_name=JOT_"
        ),
        volumes=[f"{STATION_DATA_PATH}:/data"],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 2: Geocode stations
    # Geocodes station locations using HERE Geocoding API
    geocode_stations = DockerOperator(
        task_id="geocode_stations",
        image="environmental/geocode:latest",
        command=(
            "--input_file=/data/table_data_2.json "
            "--output_file=/data/reconciled_table_2.json "
            "--column_name=location "
            "--reconciliator_id=geocodingHere "
            "--dataset_id=2"
        ),
        volumes=[f"{STATION_DATA_PATH}:/data"],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 3: Fetch historical weather
    # Fetches historical weather data for station locations via OpenMeteo API
    fetch_historical_weather = DockerOperator(
        task_id="fetch_historical_weather",
        image="environmental/fetch-weather:latest",
        command=(
            "--input_file=/data/reconciled_table_2.json "
            "--output_file=/data/open_meteo_2.json"
        ),
        volumes=[f"{STATION_DATA_PATH}:/data"],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 4: Classify land use
    # Classifies surrounding land use for each station via Geoapify API
    classify_land_use = DockerOperator(
        task_id="classify_land_use",
        image="environmental/land-use:latest",
        command=(
            "--input_file=/data/open_meteo_2.json "
            "--output_file=/data/land_use_2.json"
        ),
        volumes=[f"{STATION_DATA_PATH}:/data"],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 5: Fetch population density
    # Adds population-density context for each station via WorldPop API
    fetch_population_density = DockerOperator(
        task_id="fetch_population_density",
        image="environmental/population-density:latest",
        command=(
            "--input_file=/data/land_use_2.json "
            "--output_file=/data/pop_density_2.json"
        ),
        volumes=[f"{STATION_DATA_PATH}:/data"],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 6: Calculate risk score
    # Computes composite environmental risk score
    calculate_risk_score = DockerOperator(
        task_id="calculate_risk_score",
        image="environmental/risk-score:latest",
        command=(
            "--input_file=/data/pop_density_2.json "
            "--output_file=/data/column_extended_2.json"
        ),
        volumes=[f"{STATION_DATA_PATH}:/data"],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 7: Save environmental dataset
    # Materializes the final enriched environmental dataset
    save_environmental_dataset = DockerOperator(
        task_id="save_environmental_dataset",
        image="environmental/save-dataset:latest",
        command=(
            "--input_file=/data/column_extended_2.json "
            "--output_file=/data/enriched_data_2.csv"
        ),
        volumes=[f"{STATION_DATA_PATH}:/data"],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        auto_remove=True,
        do_xcom_push=False,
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