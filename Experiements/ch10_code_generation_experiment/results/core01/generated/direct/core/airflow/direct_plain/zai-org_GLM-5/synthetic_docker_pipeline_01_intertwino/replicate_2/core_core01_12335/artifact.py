"""
Apache Airflow DAG: Containerized Semantic Enrichment Pipeline
Pipeline ID: synthetic_docker_pipeline_01_intertwino
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.docker import DockerOperator

# Default arguments for all tasks
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Shared configuration for Docker operators
DOCKER_SOCKET = "unix://var/run/docker.sock"
DATA_VOLUME_MOUNT = "/app/data:/app/data"
CONTAINER_WORKING_DIR = "/app/data"
# Assumed container network for inter-service communication
CONTAINER_NETWORK = "semt_network"

# Assumed container image names (actual names unknown)
LOAD_AND_MODIFY_IMAGE = "semt/load-and-modify:latest"
RECONCILIATION_IMAGE = "semt/reconciliation:latest"
OPENMETEO_EXTENSION_IMAGE = "semt/openmeteo-extension:latest"
COLUMN_EXTENSION_IMAGE = "semt/column-extension:latest"
SAVE_IMAGE = "semt/save:latest"


with DAG(
    dag_id="pipeline_execution_dag",
    default_args=default_args,
    description="Containerized Semantic Enrichment Pipeline - SemT-style workflow",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["semantic_enrichment", "docker", "batch"],
) as dag:

    # Task 1: Load CSV files and reshape into intermediate table-data representation
    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image=LOAD_AND_MODIFY_IMAGE,
        api_version="auto",
        docker_url=DOCKER_SOCKET,
        command=[
            "--api-url", "http://load-and-modify:3003/api/",
            "--input-pattern", "*.csv",
            "--output-pattern", "table_data_{}.json",
            "--dataset-id", "2",
            "--date-column", "Fecha_id",
            "--table-name", "JOT_{}",
        ],
        volumes=[DATA_VOLUME_MOUNT],
        working_dir=CONTAINER_WORKING_DIR,
        environment={
            "API_URL": "http://load-and-modify:3003/api/",
            "INPUT_PATTERN": "*.csv",
            "OUTPUT_PATTERN": "table_data_{}.json",
            "DATASET_ID": "2",
            "DATE_COLUMN": "Fecha_id",
            "TABLE_NAME": "JOT_{}",
        },
        network_mode=CONTAINER_NETWORK,
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 2: Reconcile values through the reconciliation service
    reconciliation = DockerOperator(
        task_id="reconciliation",
        image=RECONCILIATION_IMAGE,
        api_version="auto",
        docker_url=DOCKER_SOCKET,
        command=[
            "--api-url", "http://reconciliation:3000/api/reconciliation",
            "--reconciliator-id", "1",
            "--column-name", "column_to_reconcile",
            "--input-pattern", "table_data_*.json",
            "--output-pattern", "reconciliated_data_{}.json",
        ],
        volumes=[DATA_VOLUME_MOUNT],
        working_dir=CONTAINER_WORKING_DIR,
        environment={
            "API_URL": "http://reconciliation:3000/api/reconciliation",
            "RECONCILIATOR_ID": "1",
            "COLUMN_NAME": "column_to_reconcile",
            "INPUT_PATTERN": "table_data_*.json",
            "OUTPUT_PATTERN": "reconciliated_data_{}.json",
        },
        network_mode=CONTAINER_NETWORK,
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 3: Enrich reconciled data with OpenMeteo weather properties
    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image=OPENMETEO_EXTENSION_IMAGE,
        api_version="auto",
        docker_url=DOCKER_SOCKET,
        command=[
            "--api-url", "http://openmeteo:3000/api/extension",
            "--extender-id", "1",
            "--properties", "temperature,humidity",
            "--input-pattern", "reconciliated_data_*.json",
            "--output-pattern", "openmeteo_extended_data_{}.json",
        ],
        volumes=[DATA_VOLUME_MOUNT],
        working_dir=CONTAINER_WORKING_DIR,
        environment={
            "API_URL": "http://openmeteo:3000/api/extension",
            "EXTENDER_ID": "1",
            "PROPERTIES": "temperature,humidity",
            "INPUT_PATTERN": "reconciliated_data_*.json",
            "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json",
        },
        network_mode=CONTAINER_NETWORK,
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 4: Extend weather-enriched records with additional columns
    column_extension = DockerOperator(
        task_id="column_extension",
        image=COLUMN_EXTENSION_IMAGE,
        api_version="auto",
        docker_url=DOCKER_SOCKET,
        command=[
            "--api-url", "http://column-extension:3000/api/extension",
            "--id-extender", "1",
            "--properties", "property1,property2",
            "--input-pattern", "openmeteo_extended_data_*.json",
            "--output-pattern", "column_extended_data_{}.json",
        ],
        volumes=[DATA_VOLUME_MOUNT],
        working_dir=CONTAINER_WORKING_DIR,
        environment={
            "API_URL": "http://column-extension:3000/api/extension",
            "ID_EXTENDER": "1",
            "PROPERTIES": "property1,property2",
            "INPUT_PATTERN": "openmeteo_extended_data_*.json",
            "OUTPUT_PATTERN": "column_extended_data_{}.json",
        },
        network_mode=CONTAINER_NETWORK,
        auto_remove=True,
        do_xcom_push=False,
    )

    # Task 5: Persist processed result as final CSV output
    save = DockerOperator(
        task_id="save",
        image=SAVE_IMAGE,
        api_version="auto",
        docker_url=DOCKER_SOCKET,
        command=[
            "--input-pattern", "column_extended_data_*.json",
            "--output-filename", "final_output.csv",
            "--data-directory", "/app/data",
        ],
        volumes=[DATA_VOLUME_MOUNT],
        working_dir=CONTAINER_WORKING_DIR,
        environment={
            "INPUT_PATTERN": "column_extended_data_*.json",
            "OUTPUT_FILENAME": "final_output.csv",
            "DATA_DIRECTORY": "/app/data",
        },
        network_mode=CONTAINER_NETWORK,
        auto_remove=True,
        do_xcom_push=False,
    )

    # Define linear task dependencies
    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save