from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='pipeline_execution_dag',
    default_args=default_args,
    description='Containerized Semantic Enrichment Pipeline',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['semantic_enrichment', 'docker'],
) as dag:

    # NOTE: Container image names are unknown. Replace placeholder image names with actual images.
    # NOTE: Docker network name is assumed to match pipeline ID. Adjust if different.
    # NOTE: Host path for /app/data must be provided via volume mount. Adjust host path as needed.

    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load_and_modify',  # Replace with actual image
        environment={
            'api_url': 'http://load-and-modify:3003/api/',
            'input_pattern': '*.csv',
            'output_pattern': 'table_data_{}.json',
            'dataset_id': '2',
            'date_column': 'Fecha_id',
            'table_name': 'JOT_{}'
        },
        volumes=['/app/data:/app/data:rw'],  # Ensure host path exists
        network='synthetic_docker_pipeline_01_intertwino',
        auto_remove=True,
    )

    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation',  # Replace with actual image
        environment={
            'api_url': 'http://reconciliation:3000/api/reconciliation',
            'reconciliator_id': '1',
            'column_name': 'column_to_reconcile',
            'input_pattern': 'table_data_*.json',
            'output_pattern': 'reconciliated_data_{}.json'
        },
        volumes=['/app/data:/app/data:rw'],
        network='synthetic_docker_pipeline_01_intertwino',
        auto_remove=True,
    )

    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo_extension',  # Replace with actual image
        environment={
            'api_url': 'http://openmeteo:3000/api/extension',
            'extender_id': '1',
            'properties': 'temperature,humidity',
            'input_pattern': 'reconciliated_data_*.json',
            'output_pattern': 'openmeteo_extended_data_{}.json'
        },
        volumes=['/app/data:/app/data:rw'],
        network='synthetic_docker_pipeline_01_intertwino',
        auto_remove=True,
    )

    column_extension = DockerOperator(
        task_id='column_extension',
        image='column_extension',  # Replace with actual image
        environment={
            'api_url': 'http://column-extension:3000/api/extension',
            'id_extender': '1',
            'properties': 'property1,property2',
            'input_pattern': 'openmeteo_extended_data_*.json',
            'output_pattern': 'column_extended_data_{}.json'
        },
        volumes=['/app/data:/app/data:rw'],
        network='synthetic_docker_pipeline_01_intertwino',
        auto_remove=True,
    )

    save = DockerOperator(
        task_id='save',
        image='save',  # Replace with actual image
        environment={
            'input_pattern': 'column_extended_data_*.json',
            'output_filename': 'final_output.csv',
            'data_directory': '/app/data'
        },
        volumes=['/app/data:/app/data:rw'],
        network='synthetic_docker_pipeline_01_intertwino',
        auto_remove=True,
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save