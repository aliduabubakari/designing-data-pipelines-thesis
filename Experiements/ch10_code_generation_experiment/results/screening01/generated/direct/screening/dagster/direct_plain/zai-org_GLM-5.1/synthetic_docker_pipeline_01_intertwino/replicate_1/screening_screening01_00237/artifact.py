import subprocess
import json
import logging
from pathlib import Path
from typing import Any, Dict, Optional

from dagster import (
    Config,
    In,
    Out,
    Output,
    RetryPolicy,
    RunConfig,
    job,
    op,
    resource,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Container runner resource
# ---------------------------------------------------------------------------


class ContainerRunnerConfig:
    """Configuration for the Docker container runner resource."""

    def __init__(
        self,
        docker_socket: str = "unix://var/run/docker.sock",
        data_directory: str = "/app/data",
        network: str = "default",
    ):
        self.docker_socket = docker_socket
        self.data_directory = data_directory
        self.network = network


class ContainerRunner:
    """Runs Docker containers via the CLI (subprocess)."""

    def __init__(self, config: ContainerRunnerConfig):
        self._config = config

    def run_container(
        self,
        image: str,
        command: Optional[list] = None,
        env: Optional[Dict[str, str]] = None,
        volumes: Optional[Dict[str, str]] = None,
        remove: bool = True,
    ) -> subprocess.CompletedProcess:
        """Execute a Docker container and return the CompletedProcess."""
        docker_cmd: list = ["docker"]

        if self._config.docker_socket:
            docker_cmd += ["-H", self._config.docker_socket]

        docker_cmd.append("run")

        if remove:
            docker_cmd.append("--rm")

        docker_cmd += ["--network", self._config.network]

        # Mount volumes
        vol = volumes or {}
        vol[self._config.data_directory] = "/app/data"
        for host_path, container_path in vol.items():
            docker_cmd += ["-v", f"{host_path}:{container_path}"]

        # Environment variables
        if env:
            for key, value in env.items():
                docker_cmd += ["-e", f"{key}={value}"]

        docker_cmd.append(image)

        if command:
            docker_cmd.extend(command)

        logger.info("Running container command: %s", " ".join(docker_cmd))

        result = subprocess.run(
            docker_cmd,
            capture_output=True,
            text=True,
            check=False,
        )

        if result.returncode != 0:
            logger.error("Container stderr: %s", result.stderr)
            raise RuntimeError(
                f"Container {image} exited with code {result.returncode}: {result.stderr}"
            )

        logger.info("Container stdout: %s", result.stdout[:2000])
        return result


@resource(
    config_schema={
        "docker_socket": str,
        "data_directory": str,
        "network": str,
    },
    description="Docker container runner resource using subprocess.",
)
def container_runner_resource(init_context):
    cfg = init_context.resource_config
    return ContainerRunner(
        ContainerRunnerConfig(
            docker_socket=cfg["docker_socket"],
            data_directory=cfg["data_directory"],
            network=cfg["network"],
        )
    )


# ---------------------------------------------------------------------------
# Per-step configuration dataclasses
# ---------------------------------------------------------------------------


class LoadAndModifyConfig(Config):
    api_url: str = "http://load-and-modify:3003/api/"
    input_pattern: str = "*.csv"
    output_pattern: str = "table_data_{}.json"
    dataset_id: int = 2
    date_column: str = "Fecha_id"
    table_name: str = "JOT_{}"
    image: str = "semt/load-and-modify:latest"


class ReconciliationConfig(Config):
    api_url: str = "http://reconciliation:3000/api/reconciliation"
    reconciliator_id: int = 1
    column_name: str = "column_to_reconcile"
    input_pattern: str = "table_data_*.json"
    output_pattern: str = "reconciliated_data_{}.json"
    image: str = "semt/reconciliation:latest"


class OpenMeteoExtensionConfig(Config):
    api_url: str = "http://openmeteo:3000/api/extension"
    extender_id: int = 1
    properties: str = "temperature,humidity"
    input_pattern: str = "reconciliated_data_*.json"
    output_pattern: str = "openmeteo_extended_data_{}.json"
    image: str = "semt/openmeteo-extension:latest"


class ColumnExtensionConfig(Config):
    api_url: str = "http://column-extension:3000/api/extension"
    id_extender: int = 1
    properties: str = "property1,property2"
    input_pattern: str = "openmeteo_extended_data_*.json"
    output_pattern: str = "column_extended_data_{}.json"
    image: str = "semt/column-extension:latest"


class SaveConfig(Config):
    input_pattern: str = "column_extended_data_*.json"
    output_filename: str = "final_output.csv"
    data_directory: str = "/app/data"
    image: str = "semt/save:latest"


# ---------------------------------------------------------------------------
# Ops
# ---------------------------------------------------------------------------


@op(
    out={"output_metadata": Out(dict)},
    retry_policy=RetryPolicy(max_retries=1),
    description="Load CSV files and reshape into intermediate table-data representation.",
)
def load_and_modify(context, config: LoadAndModifyConfig) -> dict:
    """Run the load-and-modify container."""
    runner: ContainerRunner = context.resources.container_runner

    env = {
        "API_URL": config.api_url,
        "INPUT_PATTERN": config.input_pattern,
        "OUTPUT_PATTERN": config.output_pattern,
        "DATASET_ID": str(config.dataset_id),
        "DATE_COLUMN": config.date_column,
        "TABLE_NAME": config.table_name,
    }

    result = runner.run_container(
        image=config.image,
        env=env,
    )

    metadata = {
        "step": "load_and_modify",
        "image": config.image,
        "input_pattern": config.input_pattern,
        "output_pattern": config.output_pattern,
        "returncode": result.returncode,
    }
    context.log.info("load_and_modify completed: %s", json.dumps(metadata))
    return metadata


@op(
    retry_policy=RetryPolicy(max_retries=1),
    description="Reconcile values through the reconciliation service.",
)
def reconciliation(context, output_metadata: dict, config: ReconciliationConfig) -> dict:
    """Run the reconciliation container."""
    runner: ContainerRunner = context.resources.container_runner

    env = {
        "API_URL": config.api_url,
        "RECONCILIATOR_ID": str(config.reconciliator_id),
        "COLUMN_NAME": config.column_name,
        "INPUT_PATTERN": config.input_pattern,
        "OUTPUT_PATTERN": config.output_pattern,
    }

    result = runner.run_container(
        image=config.image,
        env=env,
    )

    metadata = {
        "step": "reconciliation",
        "image": config.image,
        "input_pattern": config.input_pattern,
        "output_pattern": config.output_pattern,
        "returncode": result.returncode,
    }
    context.log.info("reconciliation completed: %s", json.dumps(metadata))
    return metadata


@op(
    retry_policy=RetryPolicy(max_retries=1),
    description="Enrich reconciled data with OpenMeteo weather properties.",
)
def openmeteo_extension(context, output_metadata: dict, config: OpenMeteoExtensionConfig) -> dict:
    """Run the OpenMeteo extension container."""
    runner: ContainerRunner = context.resources.container_runner

    env = {
        "API_URL": config.api_url,
        "EXTENDER_ID": str(config.extender_id),
        "PROPERTIES": config.properties,
        "INPUT_PATTERN": config.input_pattern,
        "OUTPUT_PATTERN": config.output_pattern,
    }

    result = runner.run_container(
        image=config.image,
        env=env,
    )

    metadata = {
        "step": "openmeteo_extension",
        "image": config.image,
        "input_pattern": config.input_pattern,
        "output_pattern": config.output_pattern,
        "returncode": result.returncode,
    }
    context.log.info("openmeteo_extension completed: %s", json.dumps(metadata))
    return metadata


@op(
    retry_policy=RetryPolicy(max_retries=1),
    description="Extend weather-enriched records with additional columns.",
)
def column_extension(context, output_metadata: dict, config: ColumnExtensionConfig) -> dict:
    """Run the column extension container."""
    runner: ContainerRunner = context.resources.container_runner

    env = {
        "API_URL": config.api_url,
        "ID_EXTENDER": str(config.id_extender),
        "PROPERTIES": config.properties,
        "INPUT_PATTERN": config.input_pattern,
        "OUTPUT_PATTERN": config.output_pattern,
    }

    result = runner.run_container(
        image=config.image,
        env=env,
    )

    metadata = {
        "step": "column_extension",
        "image": config.image,
        "input_pattern": config.input_pattern,
        "output_pattern": config.output_pattern,
        "returncode": result.returncode,
    }
    context.log.info("column_extension completed: %s", json.dumps(metadata))
    return metadata


@op(
    retry_policy=RetryPolicy(max_retries=1),
    description="Persist the processed result as a final CSV output.",
)
def save(context, output_metadata: dict, config: SaveConfig) -> dict:
    """Run the save container to produce final_output.csv."""
    runner: ContainerRunner = context.resources.container_runner

    env = {
        "INPUT_PATTERN": config.input_pattern,
        "OUTPUT_FILENAME": config.output_filename,
        "DATA_DIRECTORY": config.data_directory,
    }

    result = runner.run_container(
        image=config.image,
        env=env,
    )

    metadata = {
        "step": "save",
        "image": config.image,
        "input_pattern": config.input_pattern,
        "output_filename": config.output_filename,
        "returncode": result.returncode,
    }
    context.log.info("save completed: %s", json.dumps(metadata))
    return metadata


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------


@job(
    resource_defs={
        "container_runner": container_runner_resource.configured(
            {
                "docker_socket": "unix://var/run/docker.sock",
                "data_directory": "/app/data",
                "network": "default",
            }
        ),
    },
    description=(
        "Containerized Semantic Enrichment Pipeline – loads CSV files, "
        "reconciles values, enriches with OpenMeteo weather properties, "
        "extends columns, and saves a final CSV output."
    ),
)
def pipeline_execution_dag():
    """Linear enrichment workflow: load → reconcile → weather-enrich → extend → save."""
    loaded = load_and_modify()
    reconciled = reconciliation(loaded)
    weather_enriched = openmeteo_extension(reconciled)
    column_extended = column_extension(weather_enriched)
    save(column_extended)


# ---------------------------------------------------------------------------
# Local execution entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    pipeline_execution_dag.execute_in_process()