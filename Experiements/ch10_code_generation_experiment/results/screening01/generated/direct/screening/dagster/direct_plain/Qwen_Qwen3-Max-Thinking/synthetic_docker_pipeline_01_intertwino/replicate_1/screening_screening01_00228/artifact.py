import os
import subprocess
import sys
from typing import List

from dagster import job, op, RetryPolicy


def run_container(image: str, command: List[str], env: dict = None):
    """Minimal container execution stub using subprocess/docker CLI."""
    if env is None:
        env = os.environ.copy()
    else:
        env = {**os.environ, **env}

    # Assume docker is available on PATH and socket is mounted
    cmd = ["docker", "run", "--rm", "-v", "/app/data:/app/data"]
    for k, v in env.items():
        cmd.extend(["-e", f"{k}={v}"])
    cmd.append(image)
    cmd.extend(command)

    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Container failed: {result.stderr}")
    return result.stdout


@op(retry_policy=RetryPolicy(max_retries=1))
def load_and_modify():
    # Since exact image is unknown, use a placeholder; in practice, this would be parameterized
    run_container(
        image="load-and-modify:latest",
        command=[
            "--api_url", "http://load-and-modify:3003/api/",
            "--input_pattern", "*.csv",
            "--output_pattern", "table_data_{}.json",
            "--dataset_id", "2",
            "--date_column", "Fecha_id",
            "--table_name", "JOT_{}"
        ]
    )


@op(retry_policy=RetryPolicy(max_retries=1))
def reconciliation():
    run_container(
        image="reconciliation:latest",
        command=[
            "--api_url", "http://reconciliation:3000/api/reconciliation",
            "--reconciliator_id", "1",
            "--column_name", "column_to_reconcile",
            "--input_pattern", "table_data_*.json",
            "--output_pattern", "reconciliated_data_{}.json"
        ]
    )


@op(retry_policy=RetryPolicy(max_retries=1))
def openmeteo_extension():
    run_container(
        image="openmeteo-extension:latest",
        command=[
            "--api_url", "http://openmeteo:3000/api/extension",
            "--extender_id", "1",
            "--properties", "temperature,humidity",
            "--input_pattern", "reconciliated_data_*.json",
            "--output_pattern", "openmeteo_extended_data_{}.json"
        ]
    )


@op(retry_policy=RetryPolicy(max_retries=1))
def column_extension():
    run_container(
        image="column-extension:latest",
        command=[
            "--api_url", "http://column-extension:3000/api/extension",
            "--id_extender", "1",
            "--properties", "property1,property2",
            "--input_pattern", "openmeteo_extended_data_*.json",
            "--output_pattern", "column_extended_data_{}.json"
        ]
    )


@op(retry_policy=RetryPolicy(max_retries=1))
def save():
    run_container(
        image="save-step:latest",
        command=[
            "--input_pattern", "column_extended_data_*.json",
            "--output_filename", "final_output.csv",
            "--data_directory", "/app/data"
        ]
    )


@job
def pipeline_execution_dag():
    save(column_extension(openmeteo_extension(reconciliation(load_and_modify()))))


if __name__ == "__main__":
    pipeline_execution_dag.execute_in_process()