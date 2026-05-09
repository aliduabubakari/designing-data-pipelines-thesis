from __future__ import annotations

import datetime

from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=5),
}

with DAG(
    dag_id="synthetic_docker_pipeline_01_intertwino",
    default_args=default_args,
    start_date=datetime.datetime(2023, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["semantic_enrichment", "containerized"],
) as dag:
    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m pipeline_steps.load_and_modify",
        environment={
            "API_URL": "http://load-and-modify:3003/api/",
            "INPUT_PATTERN": "*.csv",
            "OUTPUT_PATTERN": "table_data_{}.json",
            "DATASET_ID": "2",
            "DATE_COLUMN": "Fecha_id",
            "TABLE_NAME": "JOT_{}",
        },
        volumes=["/app/data:/app/data"],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m pipeline_steps.reconciliation",
        environment={
            "API_URL": "http://reconciliation:3000/api/reconciliation",
            "RECONCILIATOR_ID": "1",
            "COLUMN_NAME": "column_to_reconcile",
            "INPUT_PATTERN": "table_data_*.json",
            "OUTPUT_PATTERN": "reconciliated_data_{}.json",
        },
        volumes=["/app/data:/app/data"],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m pipeline_steps.openmeteo_extension",
        environment={
            "API_URL": "http://openmeteo:3000/api/extension",
            "EXTENDER_ID": "1",
            "PROPERTIES": "temperature,humidity",
            "INPUT_PATTERN": "reconciliated_data_*.json",
            "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json",
        },
        volumes=["/app/data:/app/data"],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    column_extension = DockerOperator(
        task_id="column_extension",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m pipeline_steps.column_extension",
        environment={
            "API_URL": "http://column-extension:3000/api/extension",
            "ID_EXTENDER": "1",
            "PROPERTIES": "property1,property2",
            "INPUT_PATTERN": "openmeteo_extended_data_*.json",
            "OUTPUT_PATTERN": "column_extended_data_{}.json",
        },
        volumes=["/app/data:/app/data"],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    save = DockerOperator(
        task_id="save",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m pipeline_steps.save",
        environment={
            "INPUT_PATTERN": "column_extended_data_*.json",
            "OUTPUT_FILENAME": "final_output.csv",
            "DATA_DIRECTORY": "/app/data",
        },
        volumes=["/app/data:/app/data"],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save