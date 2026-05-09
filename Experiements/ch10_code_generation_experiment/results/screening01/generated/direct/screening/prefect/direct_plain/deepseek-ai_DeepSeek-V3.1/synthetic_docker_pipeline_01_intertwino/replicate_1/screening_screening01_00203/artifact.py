from prefect import flow, task
from prefect_docker import DockerContainer
from typing import List
import asyncio
import subprocess
import os

@task(retries=1)
def load_and_modify_task():
    command = [
        "docker", "run", "--rm",
        "-v", "/app/data:/app/data",
        "unknown_load_and_modify_image:latest",
        "--api_url", "http://load-and-modify:3003/api/",
        "--input_pattern", "*.csv",
        "--output_pattern", "table_data_{}.json",
        "--dataset_id", "2",
        "--date_column", "Fecha_id",
        "--table_name", "JOT_{}"
    ]
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"load_and_modify failed: {result.stderr}")
    return result.stdout

@task(retries=1)
def reconciliation_task():
    command = [
        "docker", "run", "--rm",
        "-v", "/app/data:/app/data",
        "unknown_reconciliation_image:latest",
        "--api_url", "http://reconciliation:3000/api/reconciliation",
        "--reconciliator_id", "1",
        "--column_name", "column_to_reconcile",
        "--input_pattern", "table_data_*.json",
        "--output_pattern", "reconciliated_data_{}.json"
    ]
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"reconciliation failed: {result.stderr}")
    return result.stdout

@task(retries=1)
def openmeteo_extension_task():
    command = [
        "docker", "run", "--rm",
        "-v", "/app/data:/app/data",
        "unknown_openmeteo_image:latest",
        "--api_url", "http://openmeteo:3000/api/extension",
        "--extender_id", "1",
        "--properties", "temperature,humidity",
        "--input_pattern", "reconciliated_data_*.json",
        "--output_pattern", "openmeteo_extended_data_{}.json"
    ]
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"openmeteo_extension failed: {result.stderr}")
    return result.stdout

@task(retries=1)
def column_extension_task():
    command = [
        "docker", "run", "--rm",
        "-v", "/app/data:/app/data",
        "unknown_column_extension_image:latest",
        "--api_url", "http://column-extension:3000/api/extension",
        "--id_extender", "1",
        "--properties", "property1,property2",
        "--input_pattern", "openmeteo_extended_data_*.json",
        "--output_pattern", "column_extended_data_{}.json"
    ]
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"column_extension failed: {result.stderr}")
    return result.stdout

@task(retries=1)
def save_task():
    command = [
        "docker", "run", "--rm",
        "-v", "/app/data:/app/data",
        "unknown_save_image:latest",
        "--input_pattern", "column_extended_data_*.json",
        "--output_filename", "final_output.csv",
        "--data_directory", "/app/data"
    ]
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"save failed: {result.stderr}")
    return result.stdout

@flow
def pipeline_execution_dag():
    load_result = load_and_modify_task.submit()
    recon_result = reconciliation_task.submit(wait_for=[load_result])
    openmeteo_result = openmeteo_extension_task.submit(wait_for=[recon_result])
    column_result = column_extension_task.submit(wait_for=[openmeteo_result])
    save_result = save_task.submit(wait_for=[column_result])
    return save_result

if __name__ == "__main__":
    pipeline_execution_dag()