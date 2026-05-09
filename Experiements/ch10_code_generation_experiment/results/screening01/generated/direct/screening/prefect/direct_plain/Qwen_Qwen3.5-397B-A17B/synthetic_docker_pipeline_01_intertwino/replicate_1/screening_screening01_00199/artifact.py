from prefect import flow, task
from prefect.logging import get_run_logger
import subprocess
import os
from typing import List, Optional

# Configuration Constants
# NOTE: Replace these placeholder image names with actual container images available in your environment.
IMAGE_LOAD_AND_MODIFY = "load-and-modify-image:latest"
IMAGE_RECONCILIATION = "reconciliation-image:latest"
IMAGE_OPENMETEO = "openmeteo-image:latest"
IMAGE_COLUMN_EXTENSION = "column-extension-image:latest"
IMAGE_SAVE = "save-image:latest"

DATA_DIRECTORY = "/app/data"
DOCKER_NETWORK = "host"  # Using host network to access internal APIs like http://load-and-modify:3003

# Schedule Note:
# This flow is configured for manual execution.
# To schedule, deploy this flow via Prefect Cloud or Server with a desired schedule.
# Example: prefect deployment build ... --schedule "0 9 * * *"

@task(retries=1)
def run_container_step(
    image: str,
    env_vars: dict,
    step_name: str
) -> str:
    """
    Generic task to run a docker container with specified environment variables.
    Mounts the shared data directory to ensure file persistence between steps.
    """
    logger = get_run_logger()
    logger.info(f"Starting container step: {step_name} using image: {image}")

    # Construct docker run command
    command = ["docker", "run", "--rm"]
    
    # Mount shared data directory
    command.extend(["-v", f"{DATA_DIRECTORY}:{DATA_DIRECTORY}"])
    
    # Use host network to access internal service URLs defined in pipeline description
    command.extend(["--network", DOCKER_NETWORK])
    
    # Add environment variables
    for key, value in env_vars.items():
        command.extend(["-e", f"{key}={value}"])
    
    command.append(image)

    try:
        result = subprocess.run(
            command,
            check=True,
            capture_output=True,
            text=True
        )
        logger.info(f"Completed container step: {step_name}")
        return result.stdout
    except subprocess.CalledProcessError as e:
        logger.error(f"Container step {step_name} failed: {e.stderr}")
        raise

@task(retries=1)
def load_and_modify() -> str:
    """
    Load CSV files and reshape them into the intermediate table-data representation.
    Mechanism: container_run
    """
    env_vars = {
        "API_URL": "http://load-and-modify:3003/api/",
        "INPUT_PATTERN": "*.csv",
        "OUTPUT_PATTERN": "table_data_{}.json",
        "DATASET_ID": "2",
        "DATE_COLUMN": "Fecha_id",
        "TABLE_NAME": "JOT_{}"
    }
    return run_container_step(IMAGE_LOAD_AND_MODIFY, env_vars, "load_and_modify")

@task(retries=1)
def reconciliation(previous_step_result: str) -> str:
    """
    Reconcile values through the reconciliation service.
    Mechanism: container_run
    """
    env_vars = {
        "API_URL": "http://reconciliation:3000/api/reconciliation",
        "RECONCILIATOR_ID": "1",
        "COLUMN_NAME": "column_to_reconcile",
        "INPUT_PATTERN": "table_data_*.json",
        "OUTPUT_PATTERN": "reconciliated_data_{}.json"
    }
    return run_container_step(IMAGE_RECONCILIATION, env_vars, "reconciliation")

@task(retries=1)
def openmeteo_extension(previous_step_result: str) -> str:
    """
    Enrich reconciled data with weather properties.
    Mechanism: container_run
    """
    env_vars = {
        "API_URL": "http://openmeteo:3000/api/extension",
        "EXTENDER_ID": "1",
        "PROPERTIES": "temperature,humidity",
        "INPUT_PATTERN": "reconciliated_data_*.json",
        "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json"
    }
    return run_container_step(IMAGE_OPENMETEO, env_vars, "openmeteo_extension")

@task(retries=1)
def column_extension(previous_step_result: str) -> str:
    """
    Extend the weather-enriched records with additional columns.
    Mechanism: container_run
    """
    env_vars = {
        "API_URL": "http://column-extension:3000/api/extension",
        "ID_EXTENDER": "1",
        "PROPERTIES": "property1,property2",
        "INPUT_PATTERN": "openmeteo_extended_data_*.json",
        "OUTPUT_PATTERN": "column_extended_data_{}.json"
    }
    return run_container_step(IMAGE_COLUMN_EXTENSION, env_vars, "column_extension")

@task(retries=1)
def save(previous_step_result: str) -> str:
    """
    Persist the processed result as a final CSV output.
    Mechanism: container_run
    """
    env_vars = {
        "INPUT_PATTERN": "column_extended_data_*.json",
        "OUTPUT_FILENAME": "final_output.csv",
        "DATA_DIRECTORY": DATA_DIRECTORY
    }
    return run_container_step(IMAGE_SAVE, env_vars, "save")

@flow(name="pipeline_execution_dag")
def pipeline_execution_dag():
    """
    Execute a linear containerized enrichment workflow.
    Topology: Linear
    Business Domain: semantic_enrichment
    """
    logger = get_run_logger()
    logger.info("Starting pipeline_execution_dag")

    # Linear Dependency Chain
    load_result = load_and_modify()
    reconcile_result = reconciliation(load_result)
    weather_result = openmeteo_extension(reconcile_result)
    column_result = column_extension(weather_result)
    final_result = save(column_result)

    logger.info(f"Pipeline completed. Final output status: {final_result}")
    return final_result

if __name__ == '__main__':
    pipeline_execution_dag()