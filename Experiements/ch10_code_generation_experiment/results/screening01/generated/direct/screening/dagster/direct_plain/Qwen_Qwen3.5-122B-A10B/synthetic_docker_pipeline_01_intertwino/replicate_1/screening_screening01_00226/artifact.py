import os
import subprocess
import json
import glob
from typing import Any, Dict, List, Optional

from dagster import (
    op,
    job,
    graph,
    In,
    Out,
    Output,
    Config,
    resource,
    RetryPolicy,
    ConfigurableResource,
)


class DockerResource(ConfigurableResource):
    """Resource to handle Docker container execution."""

    data_dir: str = "/app/data"
    host_data_dir: str = os.getcwd()

    def run_container(
        self,
        image: str,
        command: List[str],
        env_vars: Optional[Dict[str, str]] = None,
    ) -> str:
        """Run a Docker container and return the output path."""
        try:
            # Check if docker is available
            subprocess.run(["docker", "version"], check=True, capture_output=True)
        except (subprocess.CalledProcessError, FileNotFoundError):
            raise RuntimeError("Docker is not available or not installed.")

        # Construct volume mount
        volume_mount = f"{self.host_data_dir}:{self.data_dir}"

        # Construct command
        docker_cmd = [
            "docker",
            "run",
            "--rm",
            "-v",
            volume_mount,
        ]

        # Add environment variables
        if env_vars:
            for key, value in env_vars.items():
                docker_cmd.extend(["-e", f"{key}={value}"])

        docker_cmd.append(image)
        docker_cmd.extend(command)

        # Execute
        try:
            result = subprocess.run(
                docker_cmd,
                check=True,
                capture_output=True,
                text=True,
            )
            return result.stdout
        except subprocess.CalledProcessError as e:
            raise RuntimeError(f"Container execution failed: {e.stderr}")


class LoadAndModifyConfig(Config):
    api_url: str = "http://load-and-modify:3003/api/"
    input_pattern: str = "*.csv"
    output_pattern: str = "table_data_{}.json"
    dataset_id: int = 2
    date_column: str = "Fecha_id"
    table_name: str = "JOT_{}"
    image: str = "load-and-modify:latest"


class ReconciliationConfig(Config):
    api_url: str = "http://reconciliation:3000/api/reconciliation"
    reconciliator_id: int = 1
    column_name: str = "column_to_reconcile"
    input_pattern: str = "table_data_*.json"
    output_pattern: str = "reconciliated_data_{}.json"
    image: str = "reconciliation:latest"


class OpenMeteoExtensionConfig(Config):
    api_url: str = "http://openmeteo:3000/api/extension"
    extender_id: int = 1
    properties: str = "temperature,humidity"
    input_pattern: str = "reconciliated_data_*.json"
    output_pattern: str = "openmeteo_extended_data_{}.json"
    image: str = "openmeteo-extension:latest"


class ColumnExtensionConfig(Config):
    api_url: str = "http://column-extension:3000/api/extension"
    id_extender: int = 1
    properties: str = "property1,property2"
    input_pattern: str = "openmeteo_extended_data_*.json"
    output_pattern: str = "column_extended_data_{}.json"
    image: str = "column-extension:latest"


class SaveConfig(Config):
    input_pattern: str = "column_extended_data_*.json"
    output_filename: str = "final_output.csv"
    data_directory: str = "/app/data"
    image: str = "save:latest"


@resource
def docker_resource() -> DockerResource:
    return DockerResource()


@op(
    config_schema=LoadAndModifyConfig,
    retries=1,
    required_resource_keys={"docker"},
)
def load_and_modify(context, config: LoadAndModifyConfig) -> Output:
    """Load CSV files and reshape them into the intermediate table-data representation."""
    docker_res = context.resources.docker

    # Construct command arguments
    args = [
        "--api-url",
        config.api_url,
        "--input-pattern",
        config.input_pattern,
        "--output-pattern",
        config.output_pattern,
        "--dataset-id",
        str(config.dataset_id),
        "--date-column",
        config.date_column,
        "--table-name",
        config.table_name,
    ]

    # Run container
    docker_res.run_container(image=config.image, command=args)

    # Determine output file path
    output_file = os.path.join(docker_res.data_dir, config.output_pattern.format(config.dataset_id))
    return Output(value=output_file, output_name="output_path")


@op(
    config_schema=ReconciliationConfig,
    retries=1,
    required_resource_keys={"docker"},
)
def reconciliation(context, config: ReconciliationConfig, input_path: str) -> Output:
    """Reconcile values through the reconciliation service."""
    docker_res = context.resources.docker

    # Construct command arguments
    args = [
        "--api-url",
        config.api_url,
        "--reconciliator-id",
        str(config.reconciliator_id),
        "--column-name",
        config.column_name,
        "--input-file",
        input_path,
        "--output-pattern",
        config.output_pattern,
    ]

    # Run container
    docker_res.run_container(image=config.image, command=args)

    # Determine output file path
    output_file = os.path.join(docker_res.data_dir, config.output_pattern.format(config.reconciliator_id))
    return Output(value=output_file, output_name="output_path")


@op(
    config_schema=OpenMeteoExtensionConfig,
    retries=1,
    required_resource_keys={"docker"},
)
def openmeteo_extension(context, config: OpenMeteoExtensionConfig, input_path: str) -> Output:
    """Enrich reconciled data with weather properties."""
    docker_res = context.resources.docker

    # Construct command arguments
    args = [
        "--api-url",
        config.api_url,
        "--extender-id",
        str(config.extender_id),
        "--properties",
        config.properties,
        "--input-file",
        input_path,
        "--output-pattern",
        config.output_pattern,
    ]

    # Run container
    docker_res.run_container(image=config.image, command=args)

    # Determine output file path
    output_file = os.path.join(docker_res.data_dir, config.output_pattern.format(config.extender_id))
    return Output(value=output_file, output_name="output_path")


@op(
    config_schema=ColumnExtensionConfig,
    retries=1,
    required_resource_keys={"docker"},
)
def column_extension(context, config: ColumnExtensionConfig, input_path: str) -> Output:
    """Extend the weather-enriched records with additional columns."""
    docker_res = context.resources.docker

    # Construct command arguments
    args = [
        "--api-url",
        config.api_url,
        "--id-extender",
        str(config.id_extender),
        "--properties",
        config.properties,
        "--input-file",
        input_path,
        "--output-pattern",
        config.output_pattern,
    ]

    # Run container
    docker_res.run_container(image=config.image, command=args)

    # Determine output file path
    output_file = os.path.join(docker_res.data_dir, config.output_pattern.format(config.id_extender))
    return Output(value=output_file, output_name="output_path")


@op(
    config_schema=SaveConfig,
    retries=1,
    required_resource_keys={"docker"},
)
def save(context, config: SaveConfig, input_path: str) -> Output:
    """Persist the processed result as a final CSV output."""
    docker_res = context.resources.docker

    # Construct command arguments
    args = [
        "--input-file",
        input_path,
        "--output-filename",
        config.output_filename,
        "--data-directory",
        config.data_directory,
    ]

    # Run container
    docker_res.run_container(image=config.image, command=args)

    # Determine output file path
    output_file = os.path.join(docker_res.data_dir, config.output_filename)
    return Output(value=output_file, output_name="output_path")


@graph
def pipeline_execution_graph():
    load_output = load_and_modify()
    reconc_output = reconciliation(load_output)
    openmeteo_output = openmeteo_extension(reconc_output)
    column_output = column_extension(openmeteo_output)
    final_output = save(column_output)
    return final_output


@job(resource_defs={"docker": docker_resource})
def pipeline_execution_dag():
    pipeline_execution_graph()


if __name__ == "__main__":
    pipeline_execution_dag.execute_in_process()