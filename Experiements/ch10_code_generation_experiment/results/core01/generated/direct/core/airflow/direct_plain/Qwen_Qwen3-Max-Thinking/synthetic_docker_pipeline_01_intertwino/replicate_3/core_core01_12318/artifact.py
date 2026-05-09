from datetime import datetime
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    "owner": "semantic_enrichment",
    "retries": 1,
    "retry_delay": 60,
}

with DAG(
    dag_id="pipeline_execution_dag",
    default_args=default_args,
    description="Containerized Semantic Enrichment Pipeline",
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["semantic_enrichment", "intertwino"],
) as dag:

    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="load-and-modify:latest",
        api_version="auto",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        environment={
            "API_URL": "http://load-and-modify:3003/api/",
            "INPUT_PATTERN": "*.csv",
            "OUTPUT_PATTERN": "table_data_{}.json",
            "DATASET_ID": "2",
            "DATE_COLUMN": "Fecha_id",
            "TABLE_NAME": "JOT_{}",
        },
        command="python /app/main.py",
        working_dir="/app",
    )

    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="reconciliation:latest",
        api_version="auto",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        environment={
            "API_URL": "http://reconciliation:3000/api/reconciliation",
            "RECONCILIATOR_ID": "1",
            "COLUMN_NAME": "column_to_reconcile",
            "INPUT_PATTERN": "table_data_*.json",
            "OUTPUT_PATTERN": "reconciliated_data_{}.json",
        },
        command="python /app/main.py",
        working_dir="/app",
    )

    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="openmeteo-extension:latest",
        api_version="auto",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        environment={
            "API_URL": "http://openmeteo:3000/api/extension",
            "EXTENDER_ID": "1",
            "PROPERTIES": "temperature,humidity",
            "INPUT_PATTERN": "reconciliated_data_*.json",
            "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json",
        },
        command="python /app/main.py",
        working_dir="/app",
    )

    column_extension = DockerOperator(
        task_id="column_extension",
        image="column-extension:latest",
        api_version="auto",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        environment={
            "API_URL": "http://column-extension:3000/api/extension",
            "ID_EXTENDER": "1",
            "PROPERTIES": "property1,property2",
            "INPUT_PATTERN": "openmeteo_extended_data_*.json",
            "OUTPUT_PATTERN": "column_extended_data_{}.json",
        },
        command="python /app/main.py",
        working_dir="/app",
    )

    save = DockerOperator(
        task_id="save",
        image="save:latest",
        api_version="auto",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        environment={
            "INPUT_PATTERN": "column_extended_data_*.json",
            "OUTPUT_FILENAME": "final_output.csv",
            "DATA_DIRECTORY": "/app/data",
        },
        command="python /app/main.py",
        working_dir="/app",
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save