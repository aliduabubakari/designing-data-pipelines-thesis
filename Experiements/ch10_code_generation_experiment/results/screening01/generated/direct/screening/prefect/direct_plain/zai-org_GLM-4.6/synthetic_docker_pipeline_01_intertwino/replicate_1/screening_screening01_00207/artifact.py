from prefect import flow, task
import subprocess
import json
import os
from typing import List, Dict, Any


@task(retries=1)
def run_container_task(
    image_name: str,
    command: List[str],
    environment: Dict[str, str] = None,
    volumes: Dict[str, str] = None,
) -> Dict[str, Any]:
    """Run a containerized task using Docker CLI."""
    if environment is None:
        environment = {}
    if volumes is None:
        volumes = {}

    # Build docker run command
    docker_cmd = ["docker", "run", "--rm"]
    
    # Add volumes
    for host_path, container_path in volumes.items():
        docker_cmd.extend(["-v", f"{host_path}:{container_path}"])
    
    # Add environment variables
    for key, value in environment.items():
        docker_cmd.extend(["-e", f"{key}={value}"])
    
    # Add image and command
    docker_cmd.append(image_name)
    docker_cmd.extend(command)
    
    try:
        result = subprocess.run(
            docker_cmd,
            capture_output=True,
            text=True,
            check=True
        )
        return {"stdout": result.stdout, "stderr": result.stderr, "returncode": result.returncode}
    except subprocess.CalledProcessError as e:
        return {"stdout": e.stdout, "stderr": e.stderr, "returncode": e.returncode}


@task(retries=1)
def load_and_modify() -> List[str]:
    """Load CSV files and reshape them into intermediate table-data representation."""
    # Default container image - would be specified in real deployment
    image_name = "load-and-modify:latest"
    
    # Environment variables for the container
    env_vars = {
        "API_URL": "http://load-and-modify:3003/api/",
        "INPUT_PATTERN": "*.csv",
        "OUTPUT_PATTERN": "table_data_{}.json",
        "DATASET_ID": "2",
        "DATE_COLUMN": "Fecha_id",
        "TABLE_NAME": "JOT_{}"
    }
    
    # Volume mapping for shared data
    volume_mapping = {
        "/app/data": "/app/data"
    }
    
    # Run the container
    result = run_container_task.submit(
        image_name=image_name,
        command=["python", "process.py"],
        environment=env_vars,
        volumes=volume_mapping
    )
    
    # Return the output pattern for downstream tasks
    return ["table_data_*.json"]


@task(retries=1)
def reconciliation(input_files: List[str]) -> List[str]:
    """Reconcile values through the reconciliation service."""
    image_name = "reconciliation:latest"
    
    env_vars = {
        "API_URL": "http://reconciliation:3000/api/reconciliation",
        "RECONCILIATOR_ID": "1",
        "COLUMN_NAME": "column_to_reconcile",
        "INPUT_PATTERN": "table_data_*.json",
        "OUTPUT_PATTERN": "reconciliated_data_{}.json"
    }
    
    volume_mapping = {
        "/app/data": "/app/data"
    }
    
    result = run_container_task.submit(
        image_name=image_name,
        command=["python", "reconcile.py"],
        environment=env_vars,
        volumes=volume_mapping
    )
    
    return ["reconciliated_data_*.json"]


@task(retries=1)
def openmeteo_extension(input_files: List[str]) -> List[str]:
    """Enrich reconciled data with weather properties."""
    image_name = "openmeteo:latest"
    
    env_vars = {
        "API_URL": "http://openmeteo:3000/api/extension",
        "EXTENDER_ID": "1",
        "PROPERTIES": "temperature,humidity",
        "INPUT_PATTERN": "reconciliated_data_*.json",
        "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json"
    }
    
    volume_mapping = {
        "/app/data": "/app/data"
    }
    
    result = run_container_task.submit(
        image_name=image_name,
        command=["python", "extend.py"],
        environment=env_vars,
        volumes=volume_mapping
    )
    
    return ["openmeteo_extended_data_*.json"]


@task(retries=1)
def column_extension(input_files: List[str]) -> List[str]:
    """Extend the weather-enriched records with additional columns."""
    image_name = "column-extension:latest"
    
    env_vars = {
        "API_URL": "http://column-extension:3000/api/extension",
        "ID_EXTENDER": "1",
        "PROPERTIES": "property1,property2",
        "INPUT_PATTERN": "openmeteo_extended_data_*.json",
        "OUTPUT_PATTERN": "column_extended_data_{}.json"
    }
    
    volume_mapping = {
        "/app/data": "/app/data"
    }
    
    result = run_container_task.submit(
        image_name=image_name,
        command=["python", "extend_columns.py"],
        environment=env_vars,
        volumes=volume_mapping
    )
    
    return ["column_extended_data_*.json"]


@task(retries=1)
def save(input_files: List[str]) -> str:
    """Persist the processed result as a final CSV output."""
    image_name = "save-output:latest"
    
    env_vars = {
        "INPUT_PATTERN": "column_extended_data_*.json",
        "OUTPUT_FILENAME": "final_output.csv",
        "DATA_DIRECTORY": "/app/data"
    }
    
    volume_mapping = {
        "/app/data": "/app/data"
    }
    
    result = run_container_task.submit(
        image_name=image_name,
        command=["python", "save_csv.py"],
        environment=env_vars,
        volumes=volume_mapping
    )
    
    return "final_output.csv"


@flow(name="pipeline_execution_dag")
def containerized_semantic_enrichment_pipeline():
    """Execute a linear containerized enrichment workflow."""
    # Step 1: Load and modify CSV files
    load_output = load_and_modify.submit()
    
    # Step 2: Reconcile values
    reconciliation_output = reconciliation.submit(load_output.result())
    
    # Step 3: Enrich with OpenMeteo weather properties
    openmeteo_output = openmeteo_extension.submit(reconciliation_output.result())
    
    # Step 4: Extend columns
    column_output = column_extension.submit(openmeteo_output.result())
    
    # Step 5: Save final CSV output
    final_output = save.submit(column_output.result())
    
    return final_output.result()


if __name__ == "__main__":
    # For manual execution - deployment scheduling would be configured separately
    containerized_semantic_enrichment_pipeline()