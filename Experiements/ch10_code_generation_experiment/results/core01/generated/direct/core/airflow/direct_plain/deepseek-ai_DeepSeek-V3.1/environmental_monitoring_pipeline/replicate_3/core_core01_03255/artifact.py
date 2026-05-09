import json
from datetime import datetime
from airflow import DAG
from airflow.operators.python import BranchPythonOperator
from airflow.operators.docker_operator import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'start_date': days_ago(1),
}

with DAG(
    dag_id='environmental_monitoring_pipeline',
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context',
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:

    # Sensors for input file
    wait_for_stations_csv = FileSensor(
        task_id='wait_for_stations_csv',
        filepath='stations.csv',
        mode='reschedule',
        timeout=300,
    )

    # Step 1: load_and_modify_stations
    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='unknown_image:latest',  # Replace with actual image
        command=[
            'python', '-c',
            'import sys; sys.path.append("/app"); from main import run; run()'
        ],
        environment={
            'DATASET_ID': '2',
            'DATE_COLUMN': 'installation_date',
            'TABLE_NAME': 'JOT_',
        },
        volumes=['/path/to/workspace:/app/data'],  # Replace with actual mount
        network_mode='bridge',  # Replace if needed
        auto_remove=True,
    )

    # Step 2: geocode_stations
    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='unknown_image:latest',  # Replace with actual image
        command=[
            'python', '-c',
            'import sys; sys.path.append("/app"); from main import run; run()'
        ],
        environment={
            'COLUMN_NAME': 'location',
            'RECONCILIATOR_ID': 'geocodingHere',
            'DATASET_ID': '2',
        },
        volumes=['/path/to/workspace:/app/data'],  # Replace with actual mount
        network_mode='bridge',  # Replace if needed
        auto_remove=True,
    )

    # Step 3: fetch_historical_weather
    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='unknown_image:latest',  # Replace with actual image
        command=[
            'python', '-c',
            'import sys; sys.path.append("/app"); from main import run; run()'
        ],
        volumes=['/path/to/workspace:/app/data'],  # Replace with actual mount
        network_mode='bridge',  # Replace if needed
        auto_remove=True,
    )

    # Step 4: classify_land_use
    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='unknown_image:latest',  # Replace with actual image
        command=[
            'python', '-c',
            'import sys; sys.path.append("/app"); from main import run; run()'
        ],
        volumes=['/path/to/workspace:/app/data'],  # Replace with actual mount
        network_mode='bridge',  # Replace if needed
        auto_remove=True,
    )

    # Step 5: fetch_population_density
    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='unknown_image:latest',  # Replace with actual image
        command=[
            'python', '-c',
            'import sys; sys.path.append("/app"); from main import run; run()'
        ],
        volumes=['/path/to/workspace:/app/data'],  # Replace with actual mount
        network_mode='bridge',  # Replace if needed
        auto_remove=True,
    )

    # Step 6: calculate_risk_score
    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='unknown_image:latest',  # Replace with actual image
        command=[
            'python', '-c',
            'import sys; sys.path.append("/app"); from main import run; run()'
        ],
        volumes=['/path/to/workspace:/app/data'],  # Replace with actual mount
        network_mode='bridge',  # Replace if needed
        auto_remove=True,
    )

    # Step 7: save_environmental_dataset
    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='unknown_image:latest',  # Replace with actual image
        command=[
            'python', '-c',
            'import sys; sys.path.append("/app"); from main import run; run()'
        ],
        volumes=['/path/to/workspace:/app/data'],  # Replace with actual mount
        network_mode='bridge',  # Replace if needed
        auto_remove=True,
    )

    # Define task dependencies
    wait_for_stations_csv >> load_and_modify_stations
    load_and_modify_stations >> geocode_stations
    geocode_stations >> fetch_historical_weather
    fetch_historical_weather >> classify_land_use
    classify_land_use >> fetch_population_density
    fetch_population_density >> calculate_risk_score
    calculate_risk_score >> save_environmental_dataset