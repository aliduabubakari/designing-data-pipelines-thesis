"""
Containerized Semantic Enrichment Pipeline

Pipeline ID: synthetic_docker_pipeline_01_intertwino
Name: pipeline_execution_dag
Purpose: Execute a linear containerized enrichment workflow
"""

import subprocess
import json
from typing import Dict, Any, Optional
from pathlib import Path

from dagster import (
    job,
    op,
    resource,
    In,
    Out,
    OpExecutionContext,
    RetryPolicy,
    Field,
    String,
    Int,
)


class ContainerRunner:
    """Resource for executing Docker containers."""

    def __init__(
        self,
        docker_host: str = "unix://var/run/docker.sock",
        data_directory: str = "/app/data",
        network: Optional[str] = None,
        default_timeout: int = 3600,
    ):
        self.docker_host = docker_host
        self.data_directory = data_directory
        self.network = network
        self.default_timeout = default_timeout

    def run_container(
        self,
        image: str,
        environment: Optional[Dict[str, str]] = None,
        volumes: Optional[Dict[str, str]] = None,
        timeout: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Execute a Docker container and return results."""
        docker_cmd = ["docker"]

        # Add Docker host if not default socket
        if self.docker_host and self.docker_host != "unix://var/run/docker.sock":
            docker_cmd.extend(["-H", self.docker_host])

        docker_cmd.append("run")
        docker_cmd.append("--rm")

        # Mount data directory
        docker_cmd.extend(["-v", f"{self.data_directory}:{self.data_directory}"])

        # Add additional volume mounts
        volumes = volumes or {}
        for host_path, container_path in volumes.items():
            docker_cmd.extend(["-v", f"{host_path}:{container_path}"])

        # Add network if specified
        if self.network:
            docker_cmd.extend(["--network", self.network])

        # Add environment variables
        environment = environment or {}
        for key, value in environment.items():
            docker_cmd.extend(["-e", f"{key}={value}"])

        # Add image
        docker_cmd.append(image)

        # Execute container
        timeout_val = timeout or self.default_timeout
        try:
            result = subprocess.run(
                docker_cmd,
                capture_output=True,
                text=True,
                timeout=timeout_val,
            )
            return {
                "returncode": result.returncode,
                "stdout": result.stdout,
                "stderr": result.stderr,
                "success": result.returncode == 0,
            }
        except subprocess.TimeoutExpired:
            return {
                "returncode": -1,
                "stdout": "",
                "stderr": f"Container execution timed out after {timeout_val} seconds",
                "success": False,
            }
        except Exception as e:
            return {
                "returncode": -1,
                "stdout": "",
                "stderr": str(e),
                "success": False,
            }


@resource(
    config_schema={
        "docker_host": Field(
            String,
            default_value="unix://var/run/docker.sock",
            description="Docker host URL",
        ),
        "data_directory": Field(
            String,
            default_value="/app/data",
            description="Shared data directory path",
        ),
        "network": Field(
            String,
            is_required=False,
            description="Docker network to use",
        ),
        "default_timeout": Field(
            Int,
            default_value=3600,
            description="Default container execution timeout in seconds",
        ),
    }
)
def container_runner_resource(init_context) -> ContainerRunner:
    """Resource for running Docker containers."""
    config = init_context.resource_config
    return ContainerRunner(
        docker_host=config.get("docker_host", "unix://var/run/docker.sock"),
        data_directory=config.get("data_directory", "/app/data"),
        network=config.get("network"),
        default_timeout=config.get("default_timeout", 3600),
    )


# Container image configurations (placeholder names as exact images unknown)
CONTAINER_IMAGES = {
    "load_and_modify": "semt/load-and-modify:latest",
    "reconciliation": "semt/reconciliation:latest",
    "openmeteo_extension": "semt/openmeteo-extension:latest",
    "column_extension": "semt/column-extension:latest",
    "save": "semt/save:latest",
}


@op(
    description="Load CSV files and reshape into intermediate table-data representation",
    retry_policy=RetryPolicy(max_retries=1),
    required_resource_keys={"container_runner"},
    out=Out(Dict[str, Any]),
)
def load_and_modify(context: OpExecutionContext) -> Dict[str, Any]:
    """
    Load CSV files and reshape them into intermediate table-data representation.

    Inputs: *.csv files
    Outputs: table_data_*.json files
    """
    container_runner: ContainerRunner = context.resources.container_runner

    # Configuration parameters from pipeline spec
    api_url = "http://load-and-modify:3003/api/"
    input_pattern = "*.csv"
    output_pattern = "table_data_{}.json"
    dataset_id = 2
    date_column = "Fecha_id"
    table_name_template = "JOT_{}"

    # Environment variables for container
    env_vars = {
        "API_URL": api_url,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATASET_ID": str(dataset_id),
        "DATE_COLUMN": date_column,
        "TABLE_NAME_TEMPLATE": table_name_template,
        "DATA_DIRECTORY": container_runner.data_directory,
    }

    context.log.info(f"Starting load_and_modify with input pattern: {input_pattern}")

    # Run container
    result = container_runner.run_container(
        image=CONTAINER_IMAGES["load_and_modify"],
        environment=env_vars,
    )

    if not result["success"]:
        context.log.error(f"Container execution failed: {result['stderr']}")
        raise Exception(f"load_and_modify container failed: {result['stderr']}")

    context.log.info(f"load_and_modify completed successfully")

    return {
        "status": "success",
        "output_pattern": output_pattern,
        "output_files": f"table_data_*.json in {container_runner.data_directory}",
        "container_stdout": result["stdout"],
    }


@op(
    description="Reconcile values through the reconciliation service",
    retry_policy=RetryPolicy(max_retries=1),
    required_resource_keys={"container_runner"},
    ins={"upstream_result": In(Dict[str, Any])},
    out=Out(Dict[str, Any]),
)
def reconciliation(
    context: OpExecutionContext,
    upstream_result: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Reconcile values through the reconciliation service.

    Inputs: table_data_*.json files
    Outputs: reconciliated_data_*.json files
    """
    container_runner: ContainerRunner = context.resources.container_runner

    # Configuration parameters from pipeline spec
    api_url = "http://reconciliation:3000/api/reconciliation"
    reconciliator_id = 1
    column_name = "column_to_reconcile"
    input_pattern = "table_data_*.json"
    output_pattern = "reconciliated_data_{}.json"

    # Environment variables for container
    env_vars = {
        "API_URL": api_url,
        "RECONCILIATOR_ID": str(reconciliator_id),
        "COLUMN_NAME": column_name,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIRECTORY": container_runner.data_directory,
    }

    context.log.info(f"Starting reconciliation for input pattern: {input_pattern}")

    # Run container
    result = container_runner.run_container(
        image=CONTAINER_IMAGES["reconciliation"],
        environment=env_vars,
    )

    if not result["success"]:
        context.log.error(f"Container execution failed: {result['stderr']}")
        raise Exception(f"reconciliation container failed: {result['stderr']}")

    context.log.info(f"reconciliation completed successfully")

    return {
        "status": "success",
        "output_pattern": output_pattern,
        "output_files": f"reconciliated_data_*.json in {container_runner.data_directory}",
        "container_stdout": result["stdout"],
    }


@op(
    description="Enrich reconciled data with weather properties from OpenMeteo",
    retry_policy=RetryPolicy(max_retries=1),
    required_resource_keys={"container_runner"},
    ins={"upstream_result": In(Dict[str, Any])},
    out=Out(Dict[str, Any]),
)
def openmeteo_extension(
    context: OpExecutionContext,
    upstream_result: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Enrich reconciled data with weather properties.

    Inputs: reconciliated_data_*.json files
    Outputs: openmeteo_extended_data_*.json files
    """
    container_runner: ContainerRunner = context.resources.container_runner

    # Configuration parameters from pipeline spec
    api_url = "http://openmeteo:3000/api/extension"
    extender_id = 1
    properties = "temperature,humidity"
    input_pattern = "reconciliated_data_*.json"
    output_pattern = "openmeteo_extended_data_{}.json"

    # Environment variables for container
    env_vars = {
        "API_URL": api_url,
        "EXTENDER_ID": str(extender_id),
        "PROPERTIES": properties,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIRECTORY": container_runner.data_directory,
    }

    context.log.info(f"Starting openmeteo_extension for input pattern: {input_pattern}")

    # Run container
    result = container_runner.run_container(
        image=CONTAINER_IMAGES["openmeteo_extension"],
        environment=env_vars,
    )

    if not result["success"]:
        context.log.error(f"Container execution failed: {result['stderr']}")
        raise Exception(f"openmeteo_extension container failed: {result['stderr']}")

    context.log.info(f"openmeteo_extension completed successfully")

    return {
        "status": "success",
        "output_pattern": output_pattern,
        "output_files": f"openmeteo_extended_data_*.json in {container_runner.data_directory}",
        "container_stdout": result["stdout"],
    }


@op(
    description="Extend weather-enriched records with additional columns",
    retry_policy=RetryPolicy(max_retries=1),
    required_resource_keys={"container_runner"},
    ins={"upstream_result": In(Dict[str, Any])},
    out=Out(Dict[str, Any]),
)
def column_extension(
    context: OpExecutionContext,
    upstream_result: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Extend weather-enriched records with additional columns.

    Inputs: openmeteo_extended_data_*.json files
    Outputs: column_extended_data_*.json files
    """
    container_runner: ContainerRunner = context.resources.container_runner

    # Configuration parameters from pipeline spec
    api_url = "http://column-extension:3000/api/extension"
    id_extender = 1
    properties = "property1,property2"
    input_pattern = "openmeteo_extended_data_*.json"
    output_pattern = "column_extended_data_{}.json"

    # Environment variables for container
    env_vars = {
        "API_URL": api_url,
        "ID_EXTENDER": str(id_extender),
        "PROPERTIES": properties,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATA_DIRECTORY": container_runner.data_directory,
    }

    context.log.info(f"Starting column_extension for input pattern: {input_pattern}")

    # Run container
    result = container_runner.run_container(
        image=CONTAINER_IMAGES["column_extension"],
        environment=env_vars,
    )

    if not result["success"]:
        context.log.error(f"Container execution failed: {result['stderr']}")
        raise Exception(f"column_extension container failed: {result['stderr']}")

    context.log.info(f"column_extension completed successfully")

    return {
        "status": "success",
        "output_pattern": output_pattern,
        "output_files": f"column_extended_data_*.json in {container_runner.data_directory}",
        "container_stdout": result["stdout"],
    }


@op(
    description="Persist processed result as final CSV output",
    retry_policy=RetryPolicy(max_retries=1),
    required_resource_keys={"container_runner"},
    ins={"upstream_result": In(Dict[str, Any])},
    out=Out(Dict[str, Any]),
)
def save(
    context: OpExecutionContext,
    upstream_result: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Persist the processed result as a final CSV output.

    Inputs: column_extended_data_*.json files
    Outputs: final_output.csv
    """
    container_runner: ContainerRunner = context.resources.container_runner

    # Configuration parameters from pipeline spec
    input_pattern = "column_extended_data_*.json"
    output_filename = "final_output.csv"
    data_directory = container_runner.data_directory

    # Environment variables for container
    env_vars = {
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_FILENAME": output_filename,
        "DATA_DIRECTORY": data_directory,
    }

    context.log.info(f"Starting save for input pattern: {input_pattern}")

    # Run container
    result = container_runner.run_container(
        image=CONTAINER_IMAGES["save"],
        environment=env_vars,
    )

    if not result["success"]:
        context.log.error(f"Container execution failed: {result['stderr']}")
        raise Exception(f"save container failed: {result['stderr']}")

    context.log.info(f"save completed successfully")

    return {
        "status": "success",
        "output_file": f"{data_directory}/{output_filename}",
        "container_stdout": result["stdout"],
    }


@job(
    description="Containerized Semantic Enrichment Pipeline - Linear workflow for CSV enrichment",
    resource_defs={"container_runner": container_runner_resource},
)
def pipeline_execution_dag():
    """
    Execute a linear containerized enrichment workflow that:
    1. Loads CSV files and reshapes them into table-data representation
    2. Reconciles values through reconciliation service
    3. Enriches with OpenMeteo weather properties
    4. Extends records with additional columns
    5. Saves final CSV output

    Pipeline ID: synthetic_docker_pipeline_01_intertwino
    """
    # Linear dependency chain reflecting the pipeline topology
    load_result = load_and_modify()
    reconcile_result = reconciliation(load_result)
    openmeteo_result = openmeteo_extension(reconcile_result)
    column_result = column_extension(openmeteo_result)
    final_result = save(column_result)


if __name__ == "__main__":
    # Local execution with default configuration
    pipeline_execution_dag.execute_in_process(
        run_config={
            "resources": {
                "container_runner": {
                    "config": {
                        "docker_host": "unix://var/run/docker.sock",
                        "data_directory": "/app/data",
                        "default_timeout": 3600,
                    }
                }
            }
        }
    )