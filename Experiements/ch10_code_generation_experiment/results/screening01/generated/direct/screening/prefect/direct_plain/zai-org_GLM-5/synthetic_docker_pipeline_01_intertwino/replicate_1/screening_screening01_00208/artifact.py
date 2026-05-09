"""
Containerized Semantic Enrichment Pipeline
Pipeline ID: synthetic_docker_pipeline_01_intertwino
Name: pipeline_execution_dag
"""

import subprocess
from typing import Dict, Any, Optional

from prefect import flow, task

# Configuration constants
DATA_DIRECTORY = "/app/data"
DOCKER_SOCKET = "unix://var/run/docker.sock"

# Container image names (adjust these for your environment)
CONTAINER_IMAGES = {
    "load_and_modify": "load-and-modify:latest",
    "reconciliation": "reconciliation:latest",
    "openmeteo_extension": "openmeteo-extension:latest",
    "column_extension": "column-extension:latest",
    "save": "save-output:latest",
}


@task(retries=1)
def run_container(
    image: str,
    environment: Optional[Dict[str, str]] = None,
    volumes: Optional[Dict[str, str]] = None,
    container_name: Optional[str] = None,
    network: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Run a Docker container using subprocess.
    
    Safe subprocess-based container runner for executing
    containerized pipeline steps.
    """
    docker_cmd = ["docker", "run", "--rm"]
    
    if container_name:
        docker_cmd.extend(["--name", container_name])
    
    if network:
        docker_cmd.extend(["--network", network])
    
    if volumes:
        for host_path, container_path in volumes.items():
            docker_cmd.extend(["-v", f"{host_path}:{container_path}"])
    
    if environment:
        for key, value in environment.items():
            docker_cmd.extend(["-e", f"{key}={value}"])
    
    docker_cmd.append(image)
    
    result = subprocess.run(
        docker_cmd,
        capture_output=True,
        text=True,
        check=True
    )
    
    return {
        "exit_code": result.returncode,
        "stdout": result.stdout,
        "stderr": result.stderr,
        "success": result.returncode == 0,
    }


@task(retries=1)
def load_and_modify(
    input_pattern: str = "*.csv",
    output_pattern: str = "table_data_{}.json",
    dataset_id: int = 2,
    date_column: str = "Fecha_id",
    table_name_template: str = "JOT_{}",
    api_url: str = "http://load-and-modify:3003/api/",
) -> Dict[str, Any]:
    """
    Load CSV files and reshape them into intermediate table-data representation.
    
    Mechanism: container_run
    Inputs: *.csv
    Outputs: table_data_*.json
    """
    environment = {
        "API_URL": api_url,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "DATASET_ID": str(dataset_id),
        "DATE_COLUMN": date_column,
        "TABLE_NAME_TEMPLATE": table_name_template,
        "DATA_DIRECTORY": DATA_DIRECTORY,
    }
    
    volumes = {
        DATA_DIRECTORY: DATA_DIRECTORY,
    }
    
    result = run_container(
        image=CONTAINER_IMAGES["load_and_modify"],
        environment=environment,
        volumes=volumes,
        container_name="load_and_modify_task",
        network="pipeline_network",
    )
    
    return result


@task(retries=1)
def reconciliation(
    input_pattern: str = "table_data_*.json",
    output_pattern: str = "reconciliated_data_{}.json",
    reconciliator_id: int = 1,
    column_name: str = "column_to_reconcile",
    api_url: str = "http://reconciliation:3000/api/reconciliation",
) -> Dict[str, Any]:
    """
    Reconcile values through the reconciliation service.
    
    Mechanism: container_run
    Inputs: table_data_*.json
    Outputs: reconciliated_data_*.json
    """
    environment = {
        "API_URL": api_url,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "RECONCILIATOR_ID": str(reconciliator_id),
        "COLUMN_NAME": column_name,
        "DATA_DIRECTORY": DATA_DIRECTORY,
    }
    
    volumes = {
        DATA_DIRECTORY: DATA_DIRECTORY,
    }
    
    result = run_container(
        image=CONTAINER_IMAGES["reconciliation"],
        environment=environment,
        volumes=volumes,
        container_name="reconciliation_task",
        network="pipeline_network",
    )
    
    return result


@task(retries=1)
def openmeteo_extension(
    input_pattern: str = "reconciliated_data_*.json",
    output_pattern: str = "openmeteo_extended_data_{}.json",
    extender_id: int = 1,
    properties: str = "temperature,humidity",
    api_url: str = "http://openmeteo:3000/api/extension",
) -> Dict[str, Any]:
    """
    Enrich reconciled data with weather properties from OpenMeteo.
    
    Mechanism: container_run
    Inputs: reconciliated_data_*.json
    Outputs: openmeteo_extended_data_*.json
    """
    environment = {
        "API_URL": api_url,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "EXTENDER_ID": str(extender_id),
        "PROPERTIES": properties,
        "DATA_DIRECTORY": DATA_DIRECTORY,
    }
    
    volumes = {
        DATA_DIRECTORY: DATA_DIRECTORY,
    }
    
    result = run_container(
        image=CONTAINER_IMAGES["openmeteo_extension"],
        environment=environment,
        volumes=volumes,
        container_name="openmeteo_extension_task",
        network="pipeline_network",
    )
    
    return result


@task(retries=1)
def column_extension(
    input_pattern: str = "openmeteo_extended_data_*.json",
    output_pattern: str = "column_extended_data_{}.json",
    id_extender: int = 1,
    properties: str = "property1,property2",
    api_url: str = "http://column-extension:3000/api/extension",
) -> Dict[str, Any]:
    """
    Extend weather-enriched records with additional columns.
    
    Mechanism: container_run
    Inputs: openmeteo_extended_data_*.json
    Outputs: column_extended_data_*.json
    """
    environment = {
        "API_URL": api_url,
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_PATTERN": output_pattern,
        "ID_EXTENDER": str(id_extender),
        "PROPERTIES": properties,
        "DATA_DIRECTORY": DATA_DIRECTORY,
    }
    
    volumes = {
        DATA_DIRECTORY: DATA_DIRECTORY,
    }
    
    result = run_container(
        image=CONTAINER_IMAGES["column_extension"],
        environment=environment,
        volumes=volumes,
        container_name="column_extension_task",
        network="pipeline_network",
    )
    
    return result


@task(retries=1)
def save(
    input_pattern: str = "column_extended_data_*.json",
    output_filename: str = "final_output.csv",
) -> Dict[str, Any]:
    """
    Persist the processed result as a final CSV output.
    
    Mechanism: container_run
    Inputs: column_extended_data_*.json
    Outputs: final_output.csv
    """
    environment = {
        "INPUT_PATTERN": input_pattern,
        "OUTPUT_FILENAME": output_filename,
        "DATA_DIRECTORY": DATA_DIRECTORY,
    }
    
    volumes = {
        DATA_DIRECTORY: DATA_DIRECTORY,
    }
    
    result = run_container(
        image=CONTAINER_IMAGES["save"],
        environment=environment,
        volumes=volumes,
        container_name="save_task",
        network="pipeline_network",
    )
    
    return result


@flow(
    name="pipeline_execution_dag",
    description="Execute a linear containerized enrichment workflow that loads CSV files, reconciles values, enriches with OpenMeteo weather properties, extends columns, and saves a final CSV output.",
)
def pipeline_execution_dag(
    input_pattern: str = "*.csv",
    dataset_id: int = 2,
    date_column: str = "Fecha_id",
    table_name_template: str = "JOT_{}",
    reconciliator_id: int = 1,
    column_to_reconcile: str = "column_to_reconcile",
    extender_id: int = 1,
    weather_properties: str = "temperature,humidity",
    column_extender_id: int = 1,
    column_properties: str = "property1,property2",
    output_filename: str = "final_output.csv",
) -> Dict[str, Any]:
    """
    Containerized Semantic Enrichment Pipeline.
    
    Pipeline ID: synthetic_docker_pipeline_01_intertwino
    Topology: Linear
    Business Domain: semantic_enrichment
    
    Schedule type: Manual
    For deployment scheduling, use:
        prefect deployment build pipeline_execution_dag:pipeline_execution_dag \
            --cron "0 0 * * *"  # adjust schedule as needed
    """
    # Step 1: Load and Modify - Entry point
    load_result = load_and_modify(
        input_pattern=input_pattern,
        dataset_id=dataset_id,
        date_column=date_column,
        table_name_template=table_name_template,
    )
    
    # Step 2: Reconciliation - depends on load_and_modify
    reconciliation_result = reconciliation(
        input_pattern="table_data_*.json",
        reconciliator_id=reconciliator_id,
        column_name=column_to_reconcile,
    )
    
    # Step 3: OpenMeteo Extension - depends on reconciliation
    openmeteo_result = openmeteo_extension(
        input_pattern="reconciliated_data_*.json",
        extender_id=extender_id,
        properties=weather_properties,
    )
    
    # Step 4: Column Extension - depends on openmeteo_extension
    column_result = column_extension(
        input_pattern="openmeteo_extended_data_*.json",
        id_extender=column_extender_id,
        properties=column_properties,
    )
    
    # Step 5: Save - depends on column_extension
    save_result = save(
        input_pattern="column_extended_data_*.json",
        output_filename=output_filename,
    )
    
    return {
        "pipeline_id": "synthetic_docker_pipeline_01_intertwino",
        "load_and_modify": load_result,
        "reconciliation": reconciliation_result,
        "openmeteo_extension": openmeteo_result,
        "column_extension": column_result,
        "save": save_result,
    }


if __name__ == "__main__":
    # Local execution entry point
    result = pipeline_execution_dag()
    print(f"Pipeline completed successfully: {result['pipeline_id']}")