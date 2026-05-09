from prefect import flow, task
from prefect_docker import DockerContainer
from typing import Any
import subprocess
import json
import requests
import pandas as pd


@task(retries=1)
def load_and_modify_stations() -> str:
    """Load and format station data from CSV to JSON."""
    # Assuming container image and command are configured elsewhere
    result = DockerContainer.run(
        image="unknown-image:latest",
        command=["python", "process_stations.py", "--dataset_id=2", "--date_column=installation_date", "--table_name=JOT_"],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    return "table_data_2.json"


@task(retries=1)
def geocode_stations(input_file: str) -> str:
    """Geocode station locations using HERE API."""
    result = DockerContainer.run(
        image="unknown-geocoding-image:latest",
        command=["python", "geocode.py", "--input", input_file, "--column_name=location", "--reconciliator_id=geocodingHere", "--dataset_id=2"],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    return "reconciled_table_2.json"


@task(retries=1)
def fetch_historical_weather(input_file: str) -> str:
    """Fetch historical weather data for station locations."""
    result = DockerContainer.run(
        image="unknown-weather-image:latest",
        command=["python", "fetch_weather.py", "--input", input_file],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    return "open_meteo_2.json"


@task(retries=1)
def classify_land_use(input_file: str) -> str:
    """Classify land use for each station."""
    result = DockerContainer.run(
        image="unknown-landuse-image:latest",
        command=["python", "classify_landuse.py", "--input", input_file],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    return "land_use_2.json"


@task(retries=1)
def fetch_population_density(input_file: str) -> str:
    """Add population density context for each station."""
    result = DockerContainer.run(
        image="unknown-population-image:latest",
        command=["python", "fetch_population.py", "--input", input_file],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    return "pop_density_2.json"


@task(retries=1)
def calculate_risk_score(input_file: str) -> str:
    """Compute composite environmental risk score."""
    result = DockerContainer.run(
        image="unknown-risk-image:latest",
        command=["python", "calculate_risk.py", "--input", input_file],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    return "column_extended_2.json"


@task(retries=1)
def save_environmental_dataset(input_file: str) -> str:
    """Materialize final enriched environmental dataset."""
    result = DockerContainer.run(
        image="unknown-save-image:latest",
        command=["python", "save_dataset.py", "--input", input_file],
        volumes={"./data": {"bind": "/data", "mode": "rw"}}
    )
    return "enriched_data_2.csv"


@flow
def environmental_monitoring_network_v1():
    """Main flow for environmental monitoring pipeline."""
    # Execute steps in linear sequence
    table_data = load_and_modify_stations()
    reconciled_data = geocode_stations(table_data)
    weather_data = fetch_historical_weather(reconciled_data)
    land_use_data = classify_land_use(weather_data)
    pop_density_data = fetch_population_density(land_use_data)
    risk_data = calculate_risk_score(pop_density_data)
    final_data = save_environmental_dataset(risk_data)
    return final_data


if __name__ == "__main__":
    environmental_monitoring_network_v1()