from dagster import op, job, In, Out, Nothing
import subprocess
import os
import glob
import json
import csv
import time
from typing import List, Optional

# --- Resource stubs ---
class DockerRunner:
    """Minimal Docker runner resource stub."""
    def run_container(self, image: str, command: List[str], volumes: dict, environment: dict = None, network: str = None):
        """Execute a container with the given parameters."""
        cmd = ["docker", "run", "--rm"]
        for host_path, container_path in volumes.items():
            cmd.extend(["-v", f"{host_path}:{container_path}"])
        if environment:
            for k, v in environment.items():
                cmd.extend(["-e", f"{k}={v}"])
        if network:
            cmd.extend(["--network", network])
        cmd.append(image)
        cmd.extend(command)
        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode != 0:
            raise Exception(f"Container failed: {result.stderr}")
        return result.stdout

@op(
    retry_policy={"max_retries": 1},
    description="Load CSV files and reshape them into intermediate table-data representation."
)
def load_and_modify(context) -> None:
    """Step 1: Load and modify CSV files."""
    api_url = "http://load-and-modify:3003/api/"
    input_pattern = "*.csv"
    output_pattern = "table_data_{}.json"
    dataset_id = "2"
    date_column = "Fecha_id"
    table_name = "JOT_{}"
    data_dir = "/app/data"
    
    # Simulate container execution
    runner = DockerRunner()
    image = "load-and-modify:latest"  # Unknown exact image
    command = [
        "--api-url", api_url,
        "--input-pattern", input_pattern,
        "--output-pattern", output_pattern,
        "--dataset-id", dataset_id,
        "--date-column", date_column,
        "--table-name", table_name,
        "--data-dir", data_dir
    ]
    volumes = {data_dir: data_dir}
    
    context.log.info(f"Running load_and_modify container with image {image}")
    runner.run_container(image, command, volumes, network="pipeline-net")
    context.log.info("load_and_modify completed successfully")

@op(
    retry_policy={"max_retries": 1},
    description="Reconcile values through the reconciliation service."
)
def reconciliation(context) -> None:
    """Step 2: Reconcile values."""
    api_url = "http://reconciliation:3000/api/reconciliation"
    reconciliator_id = "1"
    column_name = "column_to_reconcile"
    input_pattern = "table_data_*.json"
    output_pattern = "reconciliated_data_{}.json"
    data_dir = "/app/data"
    
    runner = DockerRunner()
    image = "reconciliation:latest"  # Unknown exact image
    command = [
        "--api-url", api_url,
        "--reconciliator-id", reconciliator_id,
        "--column-name", column_name,
        "--input-pattern", input_pattern,
        "--output-pattern", output_pattern,
        "--data-dir", data_dir
    ]
    volumes = {data_dir: data_dir}
    
    context.log.info(f"Running reconciliation container with image {image}")
    runner.run_container(image, command, volumes, network="pipeline-net")
    context.log.info("reconciliation completed successfully")

@op(
    retry_policy={"max_retries": 1},
    description="Enrich reconciled data with weather properties."
)
def openmeteo_extension(context) -> None:
    """Step 3: Enrich with OpenMeteo weather properties."""
    api_url = "http://openmeteo:3000/api/extension"
    extender_id = "1"
    properties = "temperature,humidity"
    input_pattern = "reconciliated_data_*.json"
    output_pattern = "openmeteo_extended_data_{}.json"
    data_dir = "/app/data"
    
    runner = DockerRunner()
    image = "openmeteo-extension:latest"  # Unknown exact image
    command = [
        "--api-url", api_url,
        "--extender-id", extender_id,
        "--properties", properties,
        "--input-pattern", input_pattern,
        "--output-pattern", output_pattern,
        "--data-dir", data_dir
    ]
    volumes = {data_dir: data_dir}
    
    context.log.info(f"Running openmeteo_extension container with image {image}")
    runner.run_container(image, command, volumes, network="pipeline-net")
    context.log.info("openmeteo_extension completed successfully")

@op(
    retry_policy={"max_retries": 1},
    description="Extend weather-enriched records with additional columns."
)
def column_extension(context) -> None:
    """Step 4: Extend with additional columns."""
    api_url = "http://column-extension:3000/api/extension"
    id_extender = "1"
    properties = "property1,property2"
    input_pattern = "openmeteo_extended_data_*.json"
    output_pattern = "column_extended_data_{}.json"
    data_dir = "/app/data"
    
    runner = DockerRunner()
    image = "column-extension:latest"  # Unknown exact image
    command = [
        "--api-url", api_url,
        "--id-extender", id_extender,
        "--properties", properties,
        "--input-pattern", input_pattern,
        "--output-pattern", output_pattern,
        "--data-dir", data_dir
    ]
    volumes = {data_dir: data_dir}
    
    context.log.info(f"Running column_extension container with image {image}")
    runner.run_container(image, command, volumes, network="pipeline-net")
    context.log.info("column_extension completed successfully")

@op(
    retry_policy={"max_retries": 1},
    description="Persist the processed result as a final CSV output."
)
def save(context) -> None:
    """Step 5: Save final CSV output."""
    input_pattern = "column_extended_data_*.json"
    output_filename = "final_output.csv"
    data_dir = "/app/data"
    
    runner = DockerRunner()
    image = "save-csv:latest"  # Unknown exact image
    command = [
        "--input-pattern", input_pattern,
        "--output-filename", output_filename,
        "--data-dir", data_dir
    ]
    volumes = {data_dir: data_dir}
    
    context.log.info(f"Running save container with image {image}")
    runner.run_container(image, command, volumes, network="pipeline-net")
    context.log.info("save completed successfully")

@job(
    description="Containerized Semantic Enrichment Pipeline - linear workflow for CSV enrichment"
)
def pipeline_execution_dag():
    """Linear containerized enrichment workflow."""
    step1 = load_and_modify()
    step2 = reconciliation()
    step3 = openmeteo_extension()
    step4 = column_extension()
    step5 = save()
    
    # Define linear dependencies
    step1 >> step2 >> step3 >> step4 >> step5

if __name__ == '__main__':
    result = pipeline_execution_dag.execute_in_process()
    print(f"Pipeline execution completed: {result.success}")