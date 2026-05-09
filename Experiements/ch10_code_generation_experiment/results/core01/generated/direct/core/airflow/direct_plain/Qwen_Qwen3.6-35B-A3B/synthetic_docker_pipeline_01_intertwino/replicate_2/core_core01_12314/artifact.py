from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": 0,
}

with DAG(
    dag_id="pipeline_execution_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=["semantic_enrichment", "batch"],
) as dag:

    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="python:3.9-slim",  # Replace with actual container image if known
        command=["sh", "-c", "echo 'Executing load_and_modify' && echo 'API_URL=$API_URL'"],
        environment={
            "API_URL": "http://load-and-modify:3003/api/",
            "INPUT_PATTERN": "*.csv",
            "OUTPUT_PATTERN": "table_data_{}.json",
            "DATASET_ID": "2",
            "DATE_COLUMN": "Fecha_id",
            "TABLE_NAME": "JOT_{}",
        },
        mounts=[{"source": "/app/data", "target": "/app/data", "type": "bind"}],
        network_mode="host",  # Replace with actual network if known
        api_version="auto",
        docker_url="unix://var/run/docker.sock",
    )

    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="python:3.9-slim",
        command=["sh", "-c", "echo 'Executing reconciliation' && echo 'API_URL=$API_URL'"],
        environment={
            "API_URL": "http://reconciliation:3000/api/reconciliation",
            "RECONCILIATOR_ID": "1",
            "COLUMN_NAME": "column_to_reconcile",
            "INPUT_PATTERN": "table_data_*.json",
            "OUTPUT_PATTERN": "reconciliated_data_{}.json",
        },
        mounts=[{"source": "/app/data", "target": "/app/data", "type": "bind"}],
        network_mode="host",
        api_version="auto",
        docker_url="unix://var/run/docker.sock",
    )

    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="python:3.9-slim",
        command=["sh", "-c", "echo 'Executing openmeteo_extension' && echo 'API_URL=$API_URL'"],
        environment={
            "API_URL": "http://openmeteo:3000/api/extension",
            "EXTENDER_ID": "1",
            "PROPERTIES": "temperature,humidity",
            "INPUT_PATTERN": "reconciliated_data_*.json",
            "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json",
        },
        mounts=[{"source": "/app/data", "target": "/app/data", "type": "bind"}],
        network_mode="host",
        api_version="auto",
        docker_url="unix://var/run/docker.sock",
    )

    column_extension = DockerOperator(
        task_id="column_extension",
        image="python:3.9-slim",
        command=["sh", "-c", "echo 'Executing column_extension' && echo 'API_URL=$API_URL'"],
        environment={
            "API_URL": "http://column-extension:3000/api/extension",
            "ID_EXTENDER": "1",
            "PROPERTIES": "property1,property2",
            "INPUT_PATTERN": "openmeteo_extended_data_*.json",
            "OUTPUT_PATTERN": "column_extended_data_{}.json",
        },
        mounts=[{"source": "/app/data", "target": "/app/data", "type": "bind"}],
        network_mode="host",
        api_version="auto",
        docker_url="unix://var/run/docker.sock",
    )

    save = DockerOperator(
        task_id="save",
        image="python:3.9-slim",
        command=["sh", "-c", "echo 'Executing save' && echo 'OUTPUT_FILENAME=$OUTPUT_FILENAME'"],
        environment={
            "INPUT_PATTERN": "column_extended_data_*.json",
            "OUTPUT_FILENAME": "final_output.csv",
            "DATA_DIRECTORY": "/app/data",
        },
        mounts=[{"source": "/app/data", "target": "/app/data", "type": "bind"}],
        network_mode="host",
        api_version="auto",
        docker_url="unix://var/run/docker.sock",
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save