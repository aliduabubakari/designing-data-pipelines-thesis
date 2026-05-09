from prefect import flow, task
from prefect_docker import DockerContainer
from prefect.blocks.system import Secret
import subprocess
import json
import os
import glob
import time
from typing import List, Dict, Any, Optional

# ------------------------------------------------------------------------------
# Helper: run a container via Docker CLI (safe subprocess-based container run)
# ------------------------------------------------------------------------------
def run_container(
    image: str,
    command: Optional[List[str]] = None,
    environment: Optional[Dict[str, str]] = None,
    volumes: Optional[Dict[str, str]] = None,
    network: Optional[str] = None,
    remove: bool = True,
) -> int:
    """
    Run a Docker container using the Docker CLI.
    Returns the exit code of the container process.
    """
    cmd = ["docker", "run"]
    if remove:
        cmd.append("--rm")
    if environment:
        for k, v in environment.items():
            cmd.extend(["-e", f"{k}={v}"])
    if volumes:
        for host_path, container_path in volumes.items():
            cmd.extend(["-v", f"{host_path}:{container_path}"])
    if network:
        cmd.extend(["--network", network])
    cmd.append(image)
    if command:
        cmd.extend(command)

    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"Container failed with exit code {result.returncode}")
        print(f"STDOUT: {result.stdout}")
        print(f"STDERR: {result.stderr}")
    return result.returncode


# ------------------------------------------------------------------------------
# Task definitions
# ------------------------------------------------------------------------------
@task(retries=1)
def load_and_modify(
    api_url: str = "http://load-and-modify:3003/api/",
    input_pattern: str = "*.csv",
    output_pattern: str = "table_data_{}.json",
    dataset_id: int = 2,
    date_column: str = "Fecha_id",
    table_name: str = "JOT_{}",
    data_directory: str = "/app/data",
    container_image: str = "load-and-modify:latest",
    container_network: str = "host",
) -> int:
    """
    Load CSV files and reshape them into the intermediate table-data representation.
    Mechanism: container_run
    """
    volumes = {data_directory: data_directory}
    environment = {
        "API_URL": api_url,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATASET_ID": str(dataset_id),
        "DATE_COLUMN": date_column,
        "TABLE_NAME": table_name,
        "DATA_DIR": data_directory,
    }
    exit_code = run_container(
        image=container_image,
        environment=environment,
        volumes=volumes,
        network=container_network,
    )
    if exit_code != 0:
        raise RuntimeError(f"load_and_modify container failed with exit code {exit_code}")
    return exit_code


@task(retries=1)
def reconciliation(
    api_url: str = "http://reconciliation:3000/api/reconciliation",
    reconciliator_id: int = 1,
    column_name: str = "column_to_reconcile",
    input_pattern: str = "table_data_*.json",
    output_pattern: str = "reconciliated_data_{}.json",
    data_directory: str = "/app/data",
    container_image: str = "reconciliation:latest",
    container_network: str = "host",
) -> int:
    """
    Reconcile values through the reconciliation service.
    Mechanism: container_run
    """
    volumes = {data_directory: data_directory}
    environment = {
        "API_URL": api_url,
        "RECONCILIATOR_ID": str(reconciliator_id),
        "COLUMN_NAME": column_name,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIR": data_directory,
    }
    exit_code = run_container(
        image=container_image,
        environment=environment,
        volumes=volumes,
        network=container_network,
    )
    if exit_code != 0:
        raise RuntimeError(f"reconciliation container failed with exit code {exit_code}")
    return exit_code


@task(retries=1)
def openmeteo_extension(
    api_url: str = "http://openmeteo:3000/api/extension",
    extender_id: int = 1,
    properties: str = "temperature,humidity",
    input_pattern: str = "reconciliated_data_*.json",
    output_pattern: str = "openmeteo_extended_data_{}.json",
    data_directory: str = "/app/data",
    container_image: str = "openmeteo-extension:latest",
    container_network: str = "host",
) -> int:
    """
    Enrich reconciled data with weather properties.
    Mechanism: container_run
    """
    volumes = {data_directory: data_directory}
    environment = {
        "API_URL": api_url,
        "EXTENDER_ID": str(extender_id),
        "PROPERTIES": properties,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIR": data_directory,
    }
    exit_code = run_container(
        image=container_image,
        environment=environment,
        volumes=volumes,
        network=container_network,
    )
    if exit_code != 0:
        raise RuntimeError(f"openmeteo_extension container failed with exit code {exit_code}")
    return exit_code


@task(retries=1)
def column_extension(
    api_url: str = "http://column-extension:3000/api/extension",
    id_extender: int = 1,
    properties: str = "property1,property2",
    input_pattern: str = "openmeteo_extended_data_*.json",
    output_pattern: str = "column_extended_data_{}.json",
    data_directory: str = "/app/data",
    container_image: str = "column-extension:latest",
    container_network: str = "host",
) -> int:
    """
    Extend the weather-enriched records with additional columns.
    Mechanism: container_run
    """
    volumes = {data_directory: data_directory}
    environment = {
        "API_URL": api_url,
        "ID_EXTENDER": str(id_extender),
        "PROPERTIES": properties,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIR": data_directory,
    }
    exit_code = run_container(
        image=container_image,
        environment=environment,
        volumes=volumes,
        network=container_network,
    )
    if exit_code != 0:
        raise RuntimeError(f"column_extension container failed with exit code {exit_code}")
    return exit_code


@task(retries=1)
def save(
    input_pattern: str = "column_extended_data_*.json",
    output_filename: str = "final_output.csv",
    data_directory: str = "/app/data",
    container_image: str = "save-csv:latest",
    container_network: str = "host",
) -> int:
    """
    Persist the processed result as a final CSV output.
    Mechanism: container_run
    """
    volumes = {data_directory: data_directory}
    environment = {
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_FILENAME": output_filename,
        "DATA_DIR": data_directory,
    }
    exit_code = run_container(
        image=container_image,
        environment=environment,
        volumes=volumes,
        network=container_network,
    )
    if exit_code != 0:
        raise RuntimeError(f"save container failed with exit code {exit_code}")
    return exit_code


# ------------------------------------------------------------------------------
# Flow definition
# ------------------------------------------------------------------------------
@flow(name="pipeline_execution_dag")
def pipeline_execution_dag():
    """
    Execute a linear containerized enrichment workflow that loads CSV files,
    reconciles values, enriches with OpenMeteo weather properties, extends
    columns, and saves a final CSV output.
    """
    # Step 1: load_and_modify
    load_result = load_and_modify.submit()

    # Step 2: reconciliation (depends on load_and_modify)
    reconciliation_result = reconciliation.submit(wait_for=[load_result])

    # Step 3: openmeteo_extension (depends on reconciliation)
    openmeteo_result = openmeteo_extension.submit(wait_for=[reconciliation_result])

    # Step 4: column_extension (depends on openmeteo_extension)
    column_result = column_extension.submit(wait_for=[openmeteo_result])

    # Step 5: save (depends on column_extension)
    save_result = save.submit(wait_for=[column_result])

    # Gather final results to ensure all tasks complete and propagate exceptions
    final_exit_codes = [
        load_result.result(),
        reconciliation_result.result(),
        openmeteo_result.result(),
        column_result.result(),
        save_result.result(),
    ]
    print(f"Pipeline completed. Exit codes: {final_exit_codes}")


# ------------------------------------------------------------------------------
# Local execution entry point
# ------------------------------------------------------------------------------
if __name__ == "__main__":
    # For deployment scheduling, use:
    #   prefect deployment build pipeline_execution_dag.py:pipeline_execution_dag -n "manual_deployment"
    #   prefect deployment apply pipeline_execution_dag-deployment.yaml
    pipeline_execution_dag()