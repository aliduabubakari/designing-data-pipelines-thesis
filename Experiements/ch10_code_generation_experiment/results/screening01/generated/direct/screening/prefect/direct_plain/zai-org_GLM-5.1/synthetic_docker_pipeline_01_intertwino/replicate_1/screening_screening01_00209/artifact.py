"""Containerized Semantic Enrichment Pipeline - Prefect 2.x Flow.

Pipeline ID: synthetic_docker_pipeline_01_intertwino
Executes a linear containerized enrichment workflow that loads CSV files,
reconciles values, enriches with OpenMeteo weather properties, extends columns,
and saves a final CSV output.
"""

import subprocess
from typing import Dict, List, Optional

from prefect import flow, get_run_logger, task

# Default configuration constants
DATA_DIRECTORY = "/app/data"
DOCKER_NETWORK = "pipeline_network"
DEFAULT_TIMEOUT = 600


def _run_docker_container(
    image: str,
    environment: Optional[Dict[str, str]] = None,
    volumes: Optional[Dict[str, str]] = None,
    network: Optional[str] = None,
    command: Optional[List[str]] = None,
    timeout: int = DEFAULT_TIMEOUT,
) -> str:
    """Execute a Docker container via subprocess.

    Args:
        image: Docker image to run.
        environment: Environment variables to pass to the container.
        volumes: Volume mounts as {host_path: container_path}.
        network: Docker network to attach the container to.
        command: Optional command and arguments for the container.
        timeout: Maximum execution time in seconds.

    Returns:
        Container stdout output.

    Raises:
        RuntimeError: If the container exits with a non-zero code.
        subprocess.TimeoutExpired: If execution exceeds the timeout.
    """
    logger = get_run_logger()

    cmd: List[str] = ["docker", "run", "--rm"]

    if environment:
        for key, value in environment.items():
            cmd.extend(["-e", f"{key}={value}"])

    if volumes:
        for host_path, container_path in volumes.items():
            cmd.extend(["-v", f"{host_path}:{container_path}"])

    if network:
        cmd.extend(["--network", network])

    cmd.append(image)

    if command:
        cmd.extend(command)

    logger.info("Executing container: %s", " ".join(cmd))

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=timeout,
    )

    if result.returncode != 0:
        logger.error(
            "Container %s failed with exit code %d", image, result.returncode
        )
        logger.error("stderr: %s", result.stderr)
        raise RuntimeError(
            f"Docker container {image} failed (exit code {result.returncode}): "
            f"{result.stderr}"
        )

    logger.info("Container %s completed successfully.", image)
    if result.stdout:
        logger.debug("Container output (truncated): %s", result.stdout[:500])

    return result.stdout


@task(retries=1)
def load_and_modify(
    data_dir: str = DATA_DIRECTORY,
    docker_network: str = DOCKER_NETWORK,
) -> str:
    """Load CSV files and reshape into intermediate table-data representation.

    Reads *.csv files from the shared data directory and produces
    table_data_*.json intermediate files.
    """
    environment = {
        "API_URL": "http://load-and-modify:3003/api/",
        "INPUT_PATTERN": "*.csv",
        "OUTPUT_PATTERN": "table_data_{}.json",
        "DATASET_ID": "2",
        "DATE_COLUMN": "Fecha_id",
        "TABLE_NAME": "JOT_{}",
        "DATA_DIRECTORY": data_dir,
    }
    volumes = {data_dir: data_dir}

    return _run_docker_container(
        image="load-and-modify:latest",
        environment=environment,
        volumes=volumes,
        network=docker_network,
    )


@task(retries=1)
def reconciliation(
    data_dir: str = DATA_DIRECTORY,
    docker_network: str = DOCKER_NETWORK,
) -> str:
    """Reconcile values through the reconciliation service.

    Reads table_data_*.json files and produces reconciliated_data_*.json files.
    """
    environment = {
        "API_URL": "http://reconciliation:3000/api/reconciliation",
        "RECONCILIATOR_ID": "1",
        "COLUMN_NAME": "column_to_reconcile",
        "INPUT_PATTERN": "table_data_*.json",
        "OUTPUT_PATTERN": "reconciliated_data_{}.json",
        "DATA_DIRECTORY": data_dir,
    }
    volumes = {data_dir: data_dir}

    return _run_docker_container(
        image="reconciliation:latest",
        environment=environment,
        volumes=volumes,
        network=docker_network,
    )


@task(retries=1)
def openmeteo_extension(
    data_dir: str = DATA_DIRECTORY,
    docker_network: str = DOCKER_NETWORK,
) -> str:
    """Enrich reconciled data with weather properties from OpenMeteo.

    Reads reconciliated_data_*.json files and produces
    openmeteo_extended_data_*.json files.
    """
    environment = {
        "API_URL": "http://openmeteo:3000/api/extension",
        "EXTENDER_ID": "1",
        "PROPERTIES": "temperature,humidity",
        "INPUT_PATTERN": "reconciliated_data_*.json",
        "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json",
        "DATA_DIRECTORY": data_dir,
    }
    volumes = {data_dir: data_dir}

    return _run_docker_container(
        image="openmeteo-extension:latest",
        environment=environment,
        volumes=volumes,
        network=docker_network,
    )


@task(retries=1)
def column_extension(
    data_dir: str = DATA_DIRECTORY,
    docker_network: str = DOCKER_NETWORK,
) -> str:
    """Extend weather-enriched records with additional columns.

    Reads openmeteo_extended_data_*.json files and produces
    column_extended_data_*.json files.
    """
    environment = {
        "API_URL": "http://column-extension:3000/api/extension",
        "ID_EXTENDER": "1",
        "PROPERTIES": "property1,property2",
        "INPUT_PATTERN": "openmeteo_extended_data_*.json",
        "OUTPUT_PATTERN": "column_extended_data_{}.json",
        "DATA_DIRECTORY": data_dir,
    }
    volumes = {data_dir: data_dir}

    return _run_docker_container(
        image="column-extension:latest",
        environment=environment,
        volumes=volumes,
        network=docker_network,
    )


@task(retries=1)
def save(
    data_dir: str = DATA_DIRECTORY,
    docker_network: str = DOCKER_NETWORK,
) -> str:
    """Persist the processed result as a final CSV output.

    Reads column_extended_data_*.json files and produces final_output.csv.
    """
    environment = {
        "INPUT_PATTERN": "column_extended_data_*.json",
        "OUTPUT_FILENAME": "final_output.csv",
        "DATA_DIRECTORY": data_dir,
    }
    volumes = {data_dir: data_dir}

    return _run_docker_container(
        image="save:latest",
        environment=environment,
        volumes=volumes,
        network=docker_network,
    )


@flow(name="pipeline_execution_dag")
def pipeline_execution_dag(
    data_dir: str = DATA_DIRECTORY,
    docker_network: str = DOCKER_NETWORK,
) -> str:
    """Execute a linear containerized enrichment workflow.

    Loads CSV files, reconciles values, enriches with OpenMeteo weather
    properties, extends columns, and saves a final CSV output.

    Steps execute in strict linear order with each step depending on
    the output files produced by the previous step in the shared data directory.

    Args:
        data_dir: Shared data directory for file exchange between steps.
        docker_network: Docker network for inter-container communication.

    Returns:
        Output from the final save step.
    """
    # Linear DAG: load_and_modify -> reconciliation -> openmeteo_extension
    #             -> column_extension -> save
    # Each step reads input files produced by the prior step from data_dir
    # and writes its own output files back to data_dir.
    load_future = load_and_modify.submit(
        data_dir=data_dir, docker_network=docker_network
    )
    recon_future = reconciliation.submit(
        data_dir=data_dir, docker_network=docker_network, wait_for=[load_future]
    )
    openmeteo_future = openmeteo_extension.submit(
        data_dir=data_dir, docker_network=docker_network, wait_for=[recon_future]
    )
    column_future = column_extension.submit(
        data_dir=data_dir, docker_network=docker_network, wait_for=[openmeteo_future]
    )
    save_future = save.submit(
        data_dir=data_dir, docker_network=docker_network, wait_for=[column_future]
    )

    return save_future.result()


if __name__ == "__main__":
    # Schedule type: manual
    # For scheduled execution, create a Prefect deployment with a schedule, e.g.:
    #   prefect deployment build pipeline.py:pipeline_execution_dag \
    #       -n "semantic-enrichment" --cron "0 6 * * *"
    #   prefect deployment apply semantic-enrichment-deployment.yaml
    pipeline_execution_dag()