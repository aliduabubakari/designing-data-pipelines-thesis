from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.task_group import TaskGroup

with DAG(
    dag_id="synthetic_docker_pipeline_01_intertwino",
    default_args={
        "retries": 1,
        "owner": "airflow",
    },
    schedule_interval=None,
    catchup=False,
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    tags=["semantic_enrichment", "containerized"],
    description="Execute a linear containerized enrichment workflow that loads CSV files, reconciles values, enriches with OpenMeteo weather properties, extends columns, and saves a final CSV output.",
) as dag:
    
    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="load-and-modify:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m load_and_modify.main",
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
        mount_tmp_dir=False,
    )

    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="reconciliation:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m reconciliation.main",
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
        mount_tmp_dir=False,
    )

    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="openmeteo-extension:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m openmeteo_extension.main",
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
        mount_tmp_dir=False,
    )

    column_extension = DockerOperator(
        task_id="column_extension",
        image="column-extension:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m column_extension.main",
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
        mount_tmp_dir=False,
    )

    save = DockerOperator(
        task_id="save",
        image="data-exporter:latest",
        api_version="auto",
        auto_remove=True,
        command="python -m save.main",
        environment={
            "INPUT_PATTERN": "column_extended_data_*.json",
            "OUTPUT_FILENAME": "final_output.csv",
            "DATA_DIRECTORY": "/app/data",
        },
        volumes=["/app/data:/app/data"],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
        mount_tmp_dir=False,
    )

    # Define linear dependencies
    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save