from dagster import op, job, resource, get_dagster_logger
import subprocess
import os
import requests

logger = get_dagster_logger()

@resource
def docker_resource(init_context):
    return {"socket": "unix://var/run/docker.sock"}

@op(required_resource_keys={"docker"})
def load_and_modify(context):
    cmd = [
        "docker", "run",
        "--network", "host",
        "-v", "/app/data:/app/data",
        "load_and_modify_image:latest",
        "--api_url", "http://load-and-modify:3003/api/",
        "--input_pattern", "*.csv",
        "--output_pattern", "table_data_{}.json",
        "--dataset_id", "2",
        "--date_column", "Fecha_id",
        "--table_name", "JOT_{}"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"load_and_modify failed: {result.stderr}")
    logger.info("load_and_modify completed successfully")

@op(required_resource_keys={"docker"})
def reconciliation(context):
    cmd = [
        "docker", "run",
        "--network", "host",
        "-v", "/app/data:/app/data",
        "reconciliation_image:latest",
        "--api_url", "http://reconciliation:3000/api/reconciliation",
        "--reconciliator_id", "1",
        "--column_name", "column_to_reconcile",
        "--input_pattern", "table_data_*.json",
        "--output_pattern", "reconciliated_data_{}.json"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"reconciliation failed: {result.stderr}")
    logger.info("reconciliation completed successfully")

@op(required_resource_keys={"docker"})
def openmeteo_extension(context):
    cmd = [
        "docker", "run",
        "--network", "host",
        "-v", "/app/data:/app/data",
        "openmeteo_image:latest",
        "--api_url", "http://openmeteo:3000/api/extension",
        "--extender_id", "1",
        "--properties", "temperature,humidity",
        "--input_pattern", "reconciliated_data_*.json",
        "--output_pattern", "openmeteo_extended_data_{}.json"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"openmeteo_extension failed: {result.stderr}")
    logger.info("openmeteo_extension completed successfully")

@op(required_resource_keys={"docker"})
def column_extension(context):
    cmd = [
        "docker", "run",
        "--network", "host",
        "-v", "/app/data:/app/data",
        "column_extension_image:latest",
        "--api_url", "http://column-extension:3000/api/extension",
        "--id_extender", "1",
        "--properties", "property1,property2",
        "--input_pattern", "openmeteo_extended_data_*.json",
        "--output_pattern", "column_extended_data_{}.json"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"column_extension failed: {result.stderr}")
    logger.info("column_extension completed successfully")

@op(required_resource_keys={"docker"})
def save(context):
    cmd = [
        "docker", "run",
        "--network", "host",
        "-v", "/app/data:/app/data",
        "save_image:latest",
        "--input_pattern", "column_extended_data_*.json",
        "--output_filename", "final_output.csv",
        "--data_directory", "/app/data"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"save failed: {result.stderr}")
    logger.info("save completed successfully")

@job(resource_defs={"docker": docker_resource})
def pipeline_execution_dag():
    save(column_extension(openmeteo_extension(reconciliation(load_and_modify()))))

if __name__ == "__main__":
    pipeline_execution_dag.execute_in_process()