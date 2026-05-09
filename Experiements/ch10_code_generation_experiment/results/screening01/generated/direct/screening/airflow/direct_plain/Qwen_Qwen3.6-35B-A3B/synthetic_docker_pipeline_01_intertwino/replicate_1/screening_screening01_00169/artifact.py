from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="pipeline_execution_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=["semantic_enrichment", "batch"],
) as dag:

    # Note: Image names and network configuration should be adjusted to match the actual deployment environment.
    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="intertwino/load-and-modify:latest",
        command=["python", "main.py"],
        environment={
            "API_URL": "http://load-and-modify:3003/api/",
            "INPUT_PATTERN": "*.csv",
            "OUTPUT_PATTERN": "table_data_{}.json",
            "DATASET_ID": "2",
            "DATE_COLUMN": "Fecha_id",
            "TABLE_NAME": "JOT_{}",
        },
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="bridge",
        auto_remove="failed",
        pull_policy="always",
        docker_url="unix:///var/run/docker.sock",
        api_version="auto",
    )

    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="intertwino/reconciliation:latest",
        command=["python", "main.py"],
        environment={
            "API_URL": "http://reconciliation:3000/api/reconciliation",
            "RECONCILIATOR_ID": "1",
            "COLUMN_NAME": "column_to_reconcile",
            "INPUT_PATTERN": "table_data_*.json",
            "OUTPUT_PATTERN": "reconciliated_data_{}.json",
        },
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="bridge",
        auto_remove="failed",
        pull_policy="always",
        docker_url="unix:///var/run/docker.sock",
        api_version="auto",
    )

    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="intertwino/openmeteo-extension:latest",
        command=["python", "main.py"],
        environment={
            "API_URL": "http://openmeteo:3000/api/extension",
            "EXTENDER_ID": "1",
            "PROPERTIES": "temperature,humidity",
            "INPUT_PATTERN": "reconciliated_data_*.json",
            "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json",
        },
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="bridge",
        auto_remove="failed",
        pull_policy="always",
        docker_url="unix:///var/run/docker.sock",
        api_version="auto",
    )

    column_extension = DockerOperator(
        task_id="column_extension",
        image="intertwino/column-extension:latest",
        command=["python", "main.py"],
        environment={
            "API_URL": "http://column-extension:3000/api/extension",
            "ID_EXTENDER": "1",
            "PROPERTIES": "property1,property2",
            "INPUT_PATTERN": "openmeteo_extended_data_*.json",
            "OUTPUT_PATTERN": "column_extended_data_{}.json",
        },
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="bridge",
        auto_remove="failed",
        pull_policy="always",
        docker_url="unix:///var/run/docker.sock",
        api_version="auto",
    )

    save = DockerOperator(
        task_id="save",
        image="intertwino/save:latest",
        command=["python", "main.py"],
        environment={
            "INPUT_PATTERN": "column_extended_data_*.json",
            "OUTPUT_FILENAME": "final_output.csv",
            "DATA_DIRECTORY": "/app/data",
        },
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="bridge",
        auto_remove="failed",
        pull_policy="always",
        docker_url="unix:///var/run/docker.sock",
        api_version="auto",
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save