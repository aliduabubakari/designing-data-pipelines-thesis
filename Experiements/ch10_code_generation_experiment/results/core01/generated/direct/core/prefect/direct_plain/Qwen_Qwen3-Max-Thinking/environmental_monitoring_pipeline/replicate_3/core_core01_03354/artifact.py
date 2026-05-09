from prefect import flow, task
from prefect_docker import DockerContainer
from typing import Any


@task(retries=1)
def load_and_modify_stations():
    result = DockerContainer(
        image="orchestrator-app:latest",
        command=[
            "load_and_modify_stations",
            "--input", "stations.csv",
            "--output", "table_data_2.json",
            "--dataset_id", "2",
            "--date_column", "installation_date",
            "--table_name", "JOT_"
        ]
    ).run()
    return result


@task(retries=1)
def geocode_stations():
    result = DockerContainer(
        image="orchestrator-app:latest",
        command=[
            "geocode_stations",
            "--input", "table_data_2.json",
            "--output", "reconciled_table_2.json",
            "--column_name", "location",
            "--reconciliator_id", "geocodingHere",
            "--dataset_id", "2"
        ]
    ).run()
    return result


@task(retries=1)
def fetch_historical_weather():
    result = DockerContainer(
        image="orchestrator-app:latest",
        command=[
            "fetch_historical_weather",
            "--input", "reconciled_table_2.json",
            "--output", "open_meteo_2.json"
        ]
    ).run()
    return result


@task(retries=1)
def classify_land_use():
    result = DockerContainer(
        image="orchestrator-app:latest",
        command=[
            "classify_land_use",
            "--input", "open_meteo_2.json",
            "--output", "land_use_2.json"
        ]
    ).run()
    return result


@task(retries=1)
def fetch_population_density():
    result = DockerContainer(
        image="orchestrator-app:latest",
        command=[
            "fetch_population_density",
            "--input", "land_use_2.json",
            "--output", "pop_density_2.json"
        ]
    ).run()
    return result


@task(retries=1)
def calculate_risk_score():
    result = DockerContainer(
        image="orchestrator-app:latest",
        command=[
            "calculate_risk_score",
            "--input", "pop_density_2.json",
            "--output", "column_extended_2.json"
        ]
    ).run()
    return result


@task(retries=1)
def save_environmental_dataset():
    result = DockerContainer(
        image="orchestrator-app:latest",
        command=[
            "save_environmental_dataset",
            "--input", "column_extended_2.json",
            "--output", "enriched_data_2.csv"
        ]
    ).run()
    return result


@flow
def environmental_monitoring_network_v1():
    step1 = load_and_modify_stations.submit()
    step2 = geocode_stations.submit(wait_for=[step1])
    step3 = fetch_historical_weather.submit(wait_for=[step2])
    step4 = classify_land_use.submit(wait_for=[step3])
    step5 = fetch_population_density.submit(wait_for=[step4])
    step6 = calculate_risk_score.submit(wait_for=[step5])
    step7 = save_environmental_dataset.submit(wait_for=[step6])

    # Gather all to ensure completion
    return [
        step1.result(),
        step2.result(),
        step3.result(),
        step4.result(),
        step5.result(),
        step6.result(),
        step7.result()
    ]


if __name__ == "__main__":
    # To schedule this flow, deploy it with a schedule via Prefect Cloud/Server.
    # Example: `prefect deployment build ... --cron "0 0 * * *"`
    environmental_monitoring_network_v1()