from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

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

    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="custom-enrichment:latest",  # Replace with actual container image
        command=[
            "python", "load_and_modify.py",
            "--api_url", "http://load-and-modify:3003/api/",
            "--input_pattern", "*.csv",
            "--output_pattern", "table_data_{}.json",
            "--dataset_id", "2",
            "--date_column", "Fecha_id",
            "--table_name", "JOT_{}"
        ],
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="host",
        docker_url="unix:///var/run/docker.sock",
    )

    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="custom-enrichment:latest",  # Replace with actual container image
        command=[
            "python", "reconciliation.py",
            "--api_url", "http://reconciliation:3000/api/reconciliation",
            "--reconciliator_id", "1",
            "--column_name", "column_to_reconcile",
            "--input_pattern", "table_data_*.json",
            "--output_pattern", "reconciliated_data_{}.json"
        ],
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="host",
        docker_url="unix:///var/run/docker.sock",
    )

    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="custom-enrichment:latest",  # Replace with actual container image
        command=[
            "python", "openmeteo_extension.py",
            "--api_url", "http://openmeteo:3000/api/extension",
            "--extender_id", "1",
            "--properties", "temperature,humidity",
            "--input_pattern", "reconciliated_data_*.json",
            "--output_pattern", "openmeteo_extended_data_{}.json"
        ],
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="host",
        docker_url="unix:///var/run/docker.sock",
    )

    column_extension = DockerOperator(
        task_id="column_extension",
        image="custom-enrichment:latest",  # Replace with actual container image
        command=[
            "python", "column_extension.py",
            "--api_url", "http://column-extension:3000/api/extension",
            "--id_extender", "1",
            "--properties", "property1,property2",
            "--input_pattern", "openmeteo_extended_data_*.json",
            "--output_pattern", "column_extended_data_{}.json"
        ],
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="host",
        docker_url="unix:///var/run/docker.sock",
    )

    save = DockerOperator(
        task_id="save",
        image="custom-enrichment:latest",  # Replace with actual container image
        command=[
            "python", "save.py",
            "--input_pattern", "column_extended_data_*.json",
            "--output_filename", "final_output.csv",
            "--data_directory", "/app/data"
        ],
        volumes={"/app/data": {"bind": "/app/data", "mode": "rw"}},
        network_mode="host",
        docker_url="unix:///var/run/docker.sock",
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save