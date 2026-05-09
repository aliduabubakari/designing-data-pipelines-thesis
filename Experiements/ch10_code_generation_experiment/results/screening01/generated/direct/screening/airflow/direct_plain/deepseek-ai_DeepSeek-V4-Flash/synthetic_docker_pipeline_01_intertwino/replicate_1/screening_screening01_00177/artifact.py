"""
Containerized Semantic Enrichment Pipeline DAG

This DAG executes a linear containerized enrichment workflow that loads CSV files,
reconciles values, enriches with OpenMeteo weather properties, extends columns,
and saves a final CSV output.
"""

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

# Default arguments for tasks
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Shared data directory mount
SHARED_DATA_DIR = "/app/data"
DATA_MOUNT = Mount(source=SHARED_DATA_DIR, target=SHARED_DATA_DIR, type="bind")

# Docker socket mount for Docker-in-Docker scenarios
DOCKER_SOCK_MOUNT = Mount(source="/var/run/docker.sock", target="/var/run/docker.sock", type="bind")

# Default Docker network (assumes all containers are on the same network)
DEFAULT_NETWORK = "semantic_enrichment_network"

with DAG(
    dag_id="pipeline_execution_dag",
    default_args=default_args,
    description="Containerized Semantic Enrichment Pipeline",
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=["semantic_enrichment", "containerized"],
) as dag:

    # Task 1: load_and_modify
    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="load-and-modify:latest",
        command=[
            "--api-url", "http://load-and-modify:3003/api/",
            "--input-pattern", "*.csv",
            "--output-pattern", "table_data_{}.json",
            "--dataset-id", "2",
            "--date-column", "Fecha_id",
            "--table-name", "JOT_{}",
            "--data-directory", SHARED_DATA_DIR,
        ],
        mounts=[DATA_MOUNT, DOCKER_SOCK_MOUNT],
        network_mode=DEFAULT_NETWORK,
        docker_url="unix://var/run/docker.sock",
        auto_remove=True,
        retries=1,
    )

    # Task 2: reconciliation
    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="reconciliation:latest",
        command=[
            "--api-url", "http://reconciliation:3000/api/reconciliation",
            "--reconciliator-id", "1",
            "--column-name", "column_to_reconcile",
            "--input-pattern", "table_data_*.json",
            "--output-pattern", "reconciliated_data_{}.json",
            "--data-directory", SHARED_DATA_DIR,
        ],
        mounts=[DATA_MOUNT, DOCKER_SOCK_MOUNT],
        network_mode=DEFAULT_NETWORK,
        docker_url="unix://var/run/docker.sock",
        auto_remove=True,
        retries=1,
    )

    # Task 3: openmeteo_extension
    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="openmeteo-extension:latest",
        command=[
            "--api-url", "http://openmeteo:3000/api/extension",
            "--extender-id", "1",
            "--properties", "temperature,humidity",
            "--input-pattern", "reconciliated_data_*.json",
            "--output-pattern", "openmeteo_extended_data_{}.json",
            "--data-directory", SHARED_DATA_DIR,
        ],
        mounts=[DATA_MOUNT, DOCKER_SOCK_MOUNT],
        network_mode=DEFAULT_NETWORK,
        docker_url="unix://var/run/docker.sock",
        auto_remove=True,
        retries=1,
    )

    # Task 4: column_extension
    column_extension = DockerOperator(
        task_id="column_extension",
        image="column-extension:latest",
        command=[
            "--api-url", "http://column-extension:3000/api/extension",
            "--id-extender", "1",
            "--properties", "property1,property2",
            "--input-pattern", "openmeteo_extended_data_*.json",
            "--output-pattern", "column_extended_data_{}.json",
            "--data-directory", SHARED_DATA_DIR,
        ],
        mounts=[DATA_MOUNT, DOCKER_SOCK_MOUNT],
        network_mode=DEFAULT_NETWORK,
        docker_url="unix://var/run/docker.sock",
        auto_remove=True,
        retries=1,
    )

    # Task 5: save
    save = DockerOperator(
        task_id="save",
        image="save:latest",
        command=[
            "--input-pattern", "column_extended_data_*.json",
            "--output-filename", "final_output.csv",
            "--data-directory", SHARED_DATA_DIR,
        ],
        mounts=[DATA_MOUNT, DOCKER_SOCK_MOUNT],
        network_mode=DEFAULT_NETWORK,
        docker_url="unix://var/run/docker.sock",
        auto_remove=True,
        retries=1,
    )

    # Define task dependencies (linear pipeline)
    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save