from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect_docker import DockerContainer
from typing import List
import os


@task(retries=1)
def load_and_modify(
    data_directory: str = "/app/data",
    api_url: str = "http://load-and-modify:3003/api/",
    input_pattern: str = "*.csv",
    output_pattern: str = "table_data_{}.json",
    dataset_id: int = 2,
    date_column: str = "Fecha_id",
    table_name: str = "JOT_{}"
):
    # Build command arguments as environment or CLI args; here we pass via env
    env = {
        "API_URL": api_url,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATASET_ID": str(dataset_id),
        "DATE_COLUMN": date_column,
        "TABLE_NAME": table_name,
        "DATA_DIRECTORY": data_directory
    }
    docker_block = DockerContainer.load("load-and-modify-container")  # assumes block exists
    docker_block.run(
        command=["python", "load_and_modify.py"],
        environment=env,
        volumes=[f"{data_directory}:{data_directory}"]
    )


@task(retries=1)
def reconciliation(
    data_directory: str = "/app/data",
    api_url: str = "http://reconciliation:3000/api/reconciliation",
    reconciliator_id: int = 1,
    column_name: str = "column_to_reconcile",
    input_pattern: str = "table_data_*.json",
    output_pattern: str = "reconciliated_data_{}.json"
):
    env = {
        "API_URL": api_url,
        "RECONCILIATOR_ID": str(reconciliator_id),
        "COLUMN_NAME": column_name,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIRECTORY": data_directory
    }
    docker_block = DockerContainer.load("reconciliation-container")
    docker_block.run(
        command=["python", "reconciliation.py"],
        environment=env,
        volumes=[f"{data_directory}:{data_directory}"]
    )


@task(retries=1)
def openmeteo_extension(
    data_directory: str = "/app/data",
    api_url: str = "http://openmeteo:3000/api/extension",
    extender_id: int = 1,
    properties: str = "temperature,humidity",
    input_pattern: str = "reconciliated_data_*.json",
    output_pattern: str = "openmeteo_extended_data_{}.json"
):
    env = {
        "API_URL": api_url,
        "EXTENDER_ID": str(extender_id),
        "PROPERTIES": properties,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIRECTORY": data_directory
    }
    docker_block = DockerContainer.load("openmeteo-extension-container")
    docker_block.run(
        command=["python", "openmeteo_extension.py"],
        environment=env,
        volumes=[f"{data_directory}:{data_directory}"]
    )


@task(retries=1)
def column_extension(
    data_directory: str = "/app/data",
    api_url: str = "http://column-extension:3000/api/extension",
    id_extender: int = 1,
    properties: str = "property1,property2",
    input_pattern: str = "openmeteo_extended_data_*.json",
    output_pattern: str = "column_extended_data_{}.json"
):
    env = {
        "API_URL": api_url,
        "ID_EXTENDER": str(id_extender),
        "PROPERTIES": properties,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIRECTORY": data_directory
    }
    docker_block = DockerContainer.load("column-extension-container")
    docker_block.run(
        command=["python", "column_extension.py"],
        environment=env,
        volumes=[f"{data_directory}:{data_directory}"]
    )


@task(retries=1)
def save(
    data_directory: str = "/app/data",
    input_pattern: str = "column_extended_data_*.json",
    output_filename: str = "final_output.csv"
):
    env = {
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_FILENAME": output_filename,
        "DATA_DIRECTORY": data_directory
    }
    docker_block = DockerContainer.load("save-container")
    docker_block.run(
        command=["python", "save.py"],
        environment=env,
        volumes=[f"{data_directory}:{data_directory}"]
    )


@flow(name="pipeline_execution_dag")
def pipeline_execution_dag(data_directory: str = "/app/data"):
    # Step 1
    load_future = load_and_modify.submit(data_directory=data_directory)
    # Step 2
    reconcile_future = reconciliation.submit(data_directory=data_directory, wait_for=[load_future])
    # Step 3
    openmeteo_future = openmeteo_extension.submit(data_directory=data_directory, wait_for=[reconcile_future])
    # Step 4
    column_ext_future = column_extension.submit(data_directory=data_directory, wait_for=[openmeteo_future])
    # Step 5
    save.submit(data_directory=data_directory, wait_for=[column_ext_future])


# Note: For scheduled runs, deploy this flow and configure a schedule via Prefect Cloud/Server.
# Example deployment command:
# prefect deployment build pipeline.py:pipeline_execution_dag -n "semantic_enrichment_daily" --schedule "0 2 * * *"

if __name__ == "__main__":
    pipeline_execution_dag()