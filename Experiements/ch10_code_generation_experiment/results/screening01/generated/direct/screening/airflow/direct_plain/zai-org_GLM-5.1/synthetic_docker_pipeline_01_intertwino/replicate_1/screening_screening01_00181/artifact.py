from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    "owner": "airflow",
    "retries": 1,
    "start_date": datetime(2024, 1, 1),
}

SHARED_DATA_DIR = "/app/data"
DOCKER_SOCKET = "unix://var/run/docker.sock"
DOCKER_NETWORK = "semt_network"

with DAG(
    dag_id="pipeline_execution_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description=(
        "Containerized Semantic Enrichment Pipeline: "
        "load-and-modify -> reconciliation -> openmeteo extension -> "
        "column extension -> save"
    ),
    tags=["semantic_enrichment", "docker", "semt"],
) as dag:

    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="semt/load-and-modify:latest",
        command="",
        environment={
            "API_URL": "http://load-and-modify:3003/api/",
            "INPUT_PATTERN": "*.csv",
            "OUTPUT_PATTERN": "table_data_{}.json",
            "DATASET_ID": "2",
            "DATE_COLUMN": "Fecha_id",
            "TABLE_NAME": "JOT_{}",
            "DATA_DIRECTORY": SHARED_DATA_DIR,
        },
        volumes=[f"{SHARED_DATA_DIR}:{SHARED_DATA_DIR}"],
        docker_url=DOCKER_SOCKET,
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
        mount_tmp_dir=False,
    )

    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="semt/reconciliation:latest",
        command="",
        environment={
            "API_URL": "http://reconciliation:3000/api/reconciliation",
            "RECONCILIATOR_ID": "1",
            "COLUMN_NAME": "column_to_reconcile",
            "INPUT_PATTERN": "table_data_*.json",
            "OUTPUT_PATTERN": "reconciliated_data_{}.json",
            "DATA_DIRECTORY": SHARED_DATA_DIR,
        },
        volumes=[f"{SHARED_DATA_DIR}:{SHARED_DATA_DIR}"],
        docker_url=DOCKER_SOCKET,
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
        mount_tmp_dir=False,
    )

    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="semt/openmeteo-extension:latest",
        command="",
        environment={
            "API_URL": "http://openmeteo:3000/api/extension",
            "EXTENDER_ID": "1",
            "PROPERTIES": "temperature,humidity",
            "INPUT_PATTERN": "reconciliated_data_*.json",
            "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json",
            "DATA_DIRECTORY": SHARED_DATA_DIR,
        },
        volumes=[f"{SHARED_DATA_DIR}:{SHARED_DATA_DIR}"],
        docker_url=DOCKER_SOCKET,
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
        mount_tmp_dir=False,
    )

    column_extension = DockerOperator(
        task_id="column_extension",
        image="semt/column-extension:latest",
        command="",
        environment={
            "API_URL": "http://column-extension:3000/api/extension",
            "ID_EXTENDER": "1",
            "PROPERTIES": "property1,property2",
            "INPUT_PATTERN": "openmeteo_extended_data_*.json",
            "OUTPUT_PATTERN": "column_extended_data_{}.json",
            "DATA_DIRECTORY": SHARED_DATA_DIR,
        },
        volumes=[f"{SHARED_DATA_DIR}:{SHARED_DATA_DIR}"],
        docker_url=DOCKER_SOCKET,
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
        mount_tmp_dir=False,
    )

    save = DockerOperator(
        task_id="save",
        image="semt/save:latest",
        command="",
        environment={
            "INPUT_PATTERN": "column_extended_data_*.json",
            "OUTPUT_FILENAME": "final_output.csv",
            "DATA_DIRECTORY": SHARED_DATA_DIR,
        },
        volumes=[f"{SHARED_DATA_DIR}:{SHARED_DATA_DIR}"],
        docker_url=DOCKER_SOCKET,
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
        mount_tmp_dir=False,
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save