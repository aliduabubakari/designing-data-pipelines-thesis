from prefect import flow, task
from prefect_docker import DockerContainer
from typing import Any


@task(retries=1)
def load_and_modify_stations():
    docker_block = DockerContainer.load("default")
    docker_block.run(
        image="orchestrator-app:latest",
        command=[
            "load_and_modify_stations",
            "--input", "stations.csv",
            "--output", "table_data_2.json",
            "--dataset_id", "2",
            "--date_column", "installation_date",
            "--table_name", "JOT_"
        ],
        stream_output=True,
    )


@task(retries=1)
def geocode_stations():
    docker_block = DockerContainer.load("default")
    docker_block.run(
        image="orchestrator-app:latest",
        command=[
            "geocode_stations",
            "--input", "table_data_2.json",
            "--output", "reconciled_table_2.json",
            "--column_name", "location",
            "--reconciliator_id", "geocodingHere",
            "--dataset_id", "2"
        ],
        stream_output=True,
    )


@task(retries=1)
def fetch_historical_weather():
    docker_block = DockerContainer.load("default")
    docker_block.run(
        image="orchestrator-app:latest",
        command=[
            "fetch_historical_weather",
            "--input", "reconciled_table_2.json",
            "--output", "open_meteo_2.json"
        ],
        stream_output=True,
    )


@task(retries=1)
def classify_land_use():
    docker_block = DockerContainer.load("default")
    docker_block.run(
        image="orchestrator-app:latest",
        command=[
            "classify_land_use",
            "--input", "open_meteo_2.json",
            "--output", "land_use_2.json"
        ],
        stream_output=True,
    )


@task(retries=1)
def fetch_population_density():
    docker_block = DockerContainer.load("default")
    docker_block.run(
        image="orchestrator-app:latest",
        command=[
            "fetch_population_density",
            "--input", "land_use_2.json",
            "--output", "pop_density_2.json"
        ],
        stream_output=True,
    )


@task(retries=1)
def calculate_risk_score():
    docker_block = DockerContainer.load("default")
    docker_block.run(
        image="orchestrator-app:latest",
        command=[
            "calculate_risk_score",
            "--input", "pop_density_2.json",
            "--output", "column_extended_2.json"
        ],
        stream_output=True,
    )


@task(retries=1)
def save_environmental_dataset():
    docker_block = DockerContainer.load("default")
    docker_block.run(
        image="orchestrator-app:latest",
        command=[
            "save_environmental_dataset",
            "--input", "column_extended_2.json",
            "--output", "enriched_data_2.csv"
        ],
        stream_output=True,
    )


@flow
def environmental_monitoring_network_v1():
    # Step 1
    step1 = load_and_modify_stations.submit()
    # Step 2
    step2 = geocode_stations.submit(wait_for=[step1])
    # Step 3
    step3 = fetch_historical_weather.submit(wait_for=[step2])
    # Step 4
    step4 = classify_land_use.submit(wait_for=[step3])
    # Step 5
    step5 = fetch_population_density.submit(wait_for=[step4])
    # Step 6
    step6 = calculate_risk_score.submit(wait_for=[step5])
    # Step 7
    save_environmental_dataset(wait_for=[step6])


if __name__ == "__main__":
    # To schedule this flow, deploy it with a CronSchedule or IntervalSchedule
    # via `prefect deployment build ...` and `prefect deployment apply ...`
    environmental_monitoring_network_v1()