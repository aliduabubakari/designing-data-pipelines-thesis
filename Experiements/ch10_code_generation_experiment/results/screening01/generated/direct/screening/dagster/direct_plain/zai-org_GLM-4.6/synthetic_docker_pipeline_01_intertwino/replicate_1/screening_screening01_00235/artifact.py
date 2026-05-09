import json
import os
import subprocess
from typing import Dict, List

import requests
from dagster import (
    Field,
    In,
    JobDefinition,
    OpDefinition,
    Out,
    op,
    job,
    configured,
    DagsterInstance,
    execute_job,
)


# Resources
class ContainerRunnerResource:
    """Resource for running Docker containers."""

    def __init__(self, docker_socket: str = "unix://var/run/docker.sock"):
        self.docker_socket = docker_socket

    def run_container(
        self,
        image_name: str,
        command: List[str],
        environment: Dict[str, str] = None,
        volumes: Dict[str, str] = None,
    ) -> str:
        """Runs a Docker container and returns its stdout."""
        docker_cmd = ["docker", "run", "--rm"]
        if environment:
            for key, value in environment.items():
                docker_cmd.extend(["-e", f"{key}={value}"])
        if volumes:
            for host_path, container_path in volumes.items():
                docker_cmd.extend(["-v", f"{host_path}:{container_path}"])
        docker_cmd.append(image_name)
        docker_cmd.extend(command)

        try:
            result = subprocess.run(
                docker_cmd, check=True, capture_output=True, text=True
            )
            return result.stdout.strip()
        except subprocess.CalledProcessError as e:
            raise Exception(f"Container execution failed: {e.stderr}")


@configured(ContainerRunnerResource)
def container_runner_resource(_init_context):
    return ContainerRunnerResource()


# Ops
@op(
    required_resource_keys={"container_runner"},
    out=Out(str),
    retry_policy=1,
)
def load_and_modify(context) -> str:
    """Load CSV files and reshape them into the intermediate table-data representation."""
    container_runner = context.resources.container_runner

    # Default image name as it's unknown
    image_name = "load-and-modify:latest"
    api_url = "http://load-and-modify:3003/api/"
    input_pattern = "*.csv"
    output_pattern = "table_data_{}.json"
    dataset_id = "2"
    date_column = "Fecha_id"
    table_name = "JOT_{}"
    data_dir = "/app/data"

    # Environment variables for the container
    env_vars = {
        "API_URL": api_url,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATASET_ID": dataset_id,
        "DATE_COLUMN": date_column,
        "TABLE_NAME": table_name,
        "DATA_DIR": data_dir,
    }

    # Volume mapping
    volumes = {os.getcwd(): "/app/data"}  # Mount current dir to /app/data

    # Command to execute inside the container
    command = ["python", "run_process.py"]

    context.log.info(f"Running container {image_name} for load_and_modify step.")
    output = container_runner.run_container(
        image_name=image_name, command=command, environment=env_vars, volumes=volumes
    )
    context.log.info(f"Load and modify step completed. Output: {output}")
    return output


@op(
    required_resource_keys={"container_runner"},
    ins={"load_and_modify_output": In(str)},
    out=Out(str),
    retry_policy=1,
)
def reconciliation(context, load_and_modify_output: str) -> str:
    """Reconcile values through the reconciliation service."""
    container_runner = context.resources.container_runner

    image_name = "reconciliation:latest"
    api_url = "http://reconciliation:3000/api/reconciliation"
    reconciliator_id = "1"
    column_name = "column_to_reconcile"
    input_pattern = "table_data_*.json"
    output_pattern = "reconciliated_data_{}.json"
    data_dir = "/app/data"

    env_vars = {
        "API_URL": api_url,
        "RECONCILIATOR_ID": reconciliator_id,
        "COLUMN_NAME": column_name,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIR": data_dir,
    }

    volumes = {os.getcwd(): "/app/data"}
    command = ["python", "run_process.py"]

    context.log.info(f"Running container {image_name} for reconciliation step.")
    output = container_runner.run_container(
        image_name=image_name, command=command, environment=env_vars, volumes=volumes
    )
    context.log.info(f"Reconciliation step completed. Output: {output}")
    return output


@op(
    required_resource_keys={"container_runner"},
    ins={"reconciliation_output": In(str)},
    out=Out(str),
    retry_policy=1,
)
def openmeteo_extension(context, reconciliation_output: str) -> str:
    """Enrich reconciled data with weather properties."""
    container_runner = context.resources.container_runner

    image_name = "openmeteo:latest"
    api_url = "http://openmeteo:3000/api/extension"
    extender_id = "1"
    properties = "temperature,humidity"
    input_pattern = "reconciliated_data_*.json"
    output_pattern = "openmeteo_extended_data_{}.json"
    data_dir = "/app/data"

    env_vars = {
        "API_URL": api_url,
        "EXTENDER_ID": extender_id,
        "PROPERTIES": properties,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIR": data_dir,
    }

    volumes = {os.getcwd(): "/app/data"}
    command = ["python", "run_process.py"]

    context.log.info(f"Running container {image_name} for openmeteo_extension step.")
    output = container_runner.run_container(
        image_name=image_name, command=command, environment=env_vars, volumes=volumes
    )
    context.log.info(f"OpenMeteo extension step completed. Output: {output}")
    return output


@op(
    required_resource_keys={"container_runner"},
    ins={"openmeteo_output": In(str)},
    out=Out(str),
    retry_policy=1,
)
def column_extension(context, openmeteo_output: str) -> str:
    """Extend the weather-enriched records with additional columns."""
    container_runner = context.resources.container_runner

    image_name = "column-extension:latest"
    api_url = "http://column-extension:3000/api/extension"
    id_extender = "1"
    properties = "property1,property2"
    input_pattern = "openmeteo_extended_data_*.json"
    output_pattern = "column_extended_data_{}.json"
    data_dir = "/app/data"

    env_vars = {
        "API_URL": api_url,
        "ID_EXTENDER": id_extender,
        "PROPERTIES": properties,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIR": data_dir,
    }

    volumes = {os.getcwd(): "/app/data"}
    command = ["python", "run_process.py"]

    context.log.info(f"Running container {image_name} for column_extension step.")
    output = container_runner.run_container(
        image_name=image_name, command=command, environment=env_vars, volumes=volumes
    )
    context.log.info(f"Column extension step completed. Output: {output}")
    return output


@op(
    required_resource_keys={"container_runner"},
    ins={"column_extension_output": In(str)},
    out=Out(str),
    retry_policy=1,
)
def save(context, column_extension_output: str) -> str:
    """Persist the processed result as a final CSV output."""
    container_runner = context.resources.container_runner

    image_name = "save-csv:latest"  # Assuming a generic image for saving
    input_pattern = "column_extended_data_*.json"
    output_filename = "final_output.csv"
    data_directory = "/app/data"

    env_vars = {
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_FILENAME": output_filename,
        "DATA_DIRECTORY": data_directory,
    }

    volumes = {os.getcwd(): "/app/data"}
    command = ["python", "save_to_csv.py"]

    context.log.info(f"Running container {image_name} for save step.")
    output = container_runner.run_container(
        image_name=image_name, command=command, environment=env_vars, volumes=volumes
    )
    context.log.info(f"Save step completed. Final output: {output}")
    return output


# Job
@job(
    resource_defs={"container_runner": container_runner_resource},
    description="Execute a linear containerized enrichment workflow that loads CSV files, reconciles values, enriches with OpenMeteo weather properties, extends columns, and saves a final CSV output.",
)
def pipeline_execution_dag():
    """Containerized Semantic Enrichment Pipeline."""
    load_and_modify_result = load_and_modify()
    reconciliation_result = reconciliation(load_and_modify_result)
    openmeteo_result = openmeteo_extension(reconciliation_result)
    column_extension_result = column_extension(openmeteo_result)
    save_result = save(column_extension_result)


if __name__ == "__main__":
    # For local execution
    result = pipeline_execution_dag.execute_in_process()
    if not result.success:
        print("Job execution failed.")
        for event in result.all_node_events:
            if event.event_type_value == "STEP_FAILURE":
                print(f"Step {event.step_key} failed: {event.event_specific_data.error.message}")
    else:
        print("Job executed successfully.")