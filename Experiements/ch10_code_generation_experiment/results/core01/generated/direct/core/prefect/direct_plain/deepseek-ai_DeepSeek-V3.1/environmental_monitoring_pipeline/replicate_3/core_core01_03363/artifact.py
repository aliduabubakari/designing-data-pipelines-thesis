from prefect import flow, task
from prefect_docker import DockerContainer
from typing import Any, Dict
import subprocess
import json
import requests
from prefect.tasks import task_input_hash
from datetime import timedelta
import pandas as pd

@task(retries=1, cache_key_fn=task_input_hash, cache_expiration=timedelta(hours=1))
def load_and_modify_stations() -> str:
    """Load and format station data from CSV to JSON."""
    container = DockerContainer(
        image="unknown/station-loader:latest",  # Replace with actual image
        command=[
            "python", "load_stations.py",
            "--input", "stations.csv",
            "--output", "table_data_2.json",
            "--dataset_id", "2",
            "--date_column", "installation_date",
            "--table_name", "JOT_"
        ],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    result = container.run()
    if result.status_code != 0:
        raise Exception("Container execution failed")
    return "table_data_2.json"

@task(retries=1, cache_key_fn=task_input_hash, cache_expiration=timedelta(hours=1))
def geocode_stations(input_file: str) -> str:
    """Geocode station locations using HERE API."""
    container = DockerContainer(
        image="unknown/geocoder:latest",  # Replace with actual image
        command=[
            "python", "geocode.py",
            "--input", input_file,
            "--output", "reconciled_table_2.json",
            "--column_name", "location",
            "--reconciliator_id", "geocodingHere",
            "--dataset_id", "2"
        ],
        volumes={"./data": {"bind": "/data", "mode": "rw"}},
        environment={"HERE_API_KEY": "YOUR_API_KEY"}  # Set appropriate API key
    )
    result = container.run()
    if result.status_code != 0:
        raise Exception("Container execution failed")
    return "reconciled_table_2.json"

@task(retries=1, cache_key_fn=task_input_hash, cache_expiration=timedelta(hours=1))
def fetch_historical_weather(input_file: str) -> str:
    """Fetch historical weather data for station locations."""
    container = DockerContainer(
        image="unknown/weather-fetcher:latest",  # Replace with actual image
        command=[
            "python", "fetch_weather.py",
            "--input", input_file,
            "--output", "open_meteo_2.json"
        ],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    result = container.run()
    if result.status_code != 0:
        raise Exception("Container execution failed")
    return "open_meteo_2.json"

@task(retries=1, cache_key_fn=task_input_hash, cache_expiration=timedelta(hours=1))
def classify_land_use(input_file: str) -> str:
    """Classify land use for each station."""
    container = DockerContainer(
        image="unknown/landuse-classifier:latest",  # Replace with actual image
        command=[
            "python", "classify_landuse.py",
            "--input", input_file,
            "--output", "land_use_2.json"
        ],
        volumes={"./data": {"bind": "/data", "mode": "rw"}},
        environment={"GEOAPIFY_API_KEY": "YOUR_API_KEY"}  # Set appropriate API key
    )
    result = container.run()
    if result.status_code != 0:
        raise Exception("Container execution failed")
    return "land_use_2.json"

@task(retries=1, cache_key_fn=task_input_hash, cache_expiration=timedelta(hours=1))
def fetch_population_density(input_file: str) -> str:
    """Add population density context for each station."""
    container = DockerContainer(
        image="unknown/population-fetcher:latest",  # Replace with actual image
        command=[
            "python", "fetch_population.py",
            "--input", input_file,
            "--output", "pop_density_2.json"
        ],
        volumes={"./data": {"bind": "/data", "mode": "rw"}},
        environment{"WORLDPOP_API_KEY": "YOUR_API_KEY"}  # Set appropriate API key
    )
    result = container.run()
    if result.status_code != 0:
        raise Exception("Container execution failed")
    return "pop_density_2.json"

@task(retries=1, cache_key_fn=task_input_hash, cache_expiration=timedelta(hours=1))
def calculate_risk_score(input_file: str) -> str:
    """Compute composite environmental risk score."""
    container = DockerContainer(
        image="unknown/risk-calculator:latest",  # Replace with actual image
        command=[
            "python", "calculate_risk.py",
            "--input", input_file,
            "--output", "column_extended_2.json"
        ],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    result = container.run()
    if result.status_code != 0:
        raise Exception("Container execution failed")
    return "column_extended_2.json"

@task(retries=1, cache_key_fn=task_input_hash, cache_expiration=timedelta(hours=1))
def save_environmental_dataset(input_file: str) -> str:
    """Materialize final enriched environmental dataset."""
    container = DockerContainer(
        image="unknown/dataset-saver:latest",  # Replace with actual image
        command=[
            "python", "save_dataset.py",
            "--input", input_file,
            "--output", "enriched_data_2.csv"
        ],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    result = container.run()
    if result.status_code != 0:
        raise Exception("Container execution failed")
    return "enriched_data_2.csv"

@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline():
    """Orchestrate environmental monitoring data enrichment pipeline."""
    # Schedule comment: No recurring schedule specified
    
    stations_data = load_and_modify_stations()
    geocoded_data = geocode_stations(stations_data)
    weather_data = fetch_historical_weather(geocoded_data)
    land_use_data = classify_land_use(weather_data)
    population_data = fetch_population_density(land_use_data)
    risk_data = calculate_risk_score(population_data)
    final_dataset = save_environmental_dataset(risk_data)
    
    return final_dataset

if __name__ == "__main__":
    environmental_monitoring_pipeline()