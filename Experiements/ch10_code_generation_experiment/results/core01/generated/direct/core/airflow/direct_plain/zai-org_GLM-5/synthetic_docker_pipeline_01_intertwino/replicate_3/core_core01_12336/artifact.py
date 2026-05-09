"""
Containerized Semantic Enrichment Pipeline DAG

Pipeline ID: synthetic_docker_pipeline_01_intertwino
This DAG executes a linear containerized enrichment workflow that loads CSV files,
reconciles values, enriches with OpenMeteo weather properties, extends columns,
and saves a final CSV output.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.docker import DockerOperator

# Default arguments applied to all tasks
default_args = {
    'owner': 'airflow',
    'retries': 1,
}

# Configuration constants
DATA_DIRECTORY = '/app/data'
DOCKER_URL = 'unix://var/run/docker.sock'
# Note: Adjust network mode to match your Docker network configuration
# for inter-container API communication
DOCKER_NETWORK = 'bridge'

with DAG(
    dag_id='pipeline_execution_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    description='Containerized Semantic Enrichment Pipeline',
    tags=['semantic_enrichment', 'docker', 'batch'],
) as dag:

    # Step 1: Load and Modify
    # Load CSV files and reshape into intermediate table-data representation
    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load-and-modify:latest',
        api_version='auto',
        docker_url=DOCKER_URL,
        environment={
            'API_URL': 'http://load-and-modify:3003/api/',
            'INPUT_PATTERN': '*.csv',
            'OUTPUT_PATTERN': 'table_data_{}.json',
            'DATASET_ID': '2',
            'DATE_COLUMN': 'Fecha_id',
            'TABLE_NAME': 'JOT_{}',
            'DATA_DIRECTORY': DATA_DIRECTORY,
        },
        volumes=[f'{DATA_DIRECTORY}:{DATA_DIRECTORY}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # Step 2: Reconciliation
    # Reconcile values through the reconciliation service
    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation:latest',
        api_version='auto',
        docker_url=DOCKER_URL,
        environment={
            'API_URL': 'http://reconciliation:3000/api/reconciliation',
            'RECONCILIATOR_ID': '1',
            'COLUMN_NAME': 'column_to_reconcile',
            'INPUT_PATTERN': 'table_data_*.json',
            'OUTPUT_PATTERN': 'reconciliated_data_{}.json',
            'DATA_DIRECTORY': DATA_DIRECTORY,
        },
        volumes=[f'{DATA_DIRECTORY}:{DATA_DIRECTORY}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # Step 3: OpenMeteo Extension
    # Enrich reconciled data with weather properties
    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo-extension:latest',
        api_version='auto',
        docker_url=DOCKER_URL,
        environment={
            'API_URL': 'http://openmeteo:3000/api/extension',
            'EXTENDER_ID': '1',
            'PROPERTIES': 'temperature,humidity',
            'INPUT_PATTERN': 'reconciliated_data_*.json',
            'OUTPUT_PATTERN': 'openmeteo_extended_data_{}.json',
            'DATA_DIRECTORY': DATA_DIRECTORY,
        },
        volumes=[f'{DATA_DIRECTORY}:{DATA_DIRECTORY}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # Step 4: Column Extension
    # Extend weather-enriched records with additional columns
    column_extension = DockerOperator(
        task_id='column_extension',
        image='column-extension:latest',
        api_version='auto',
        docker_url=DOCKER_URL,
        environment={
            'API_URL': 'http://column-extension:3000/api/extension',
            'ID_EXTENDER': '1',
            'PROPERTIES': 'property1,property2',
            'INPUT_PATTERN': 'openmeteo_extended_data_*.json',
            'OUTPUT_PATTERN': 'column_extended_data_{}.json',
            'DATA_DIRECTORY': DATA_DIRECTORY,
        },
        volumes=[f'{DATA_DIRECTORY}:{DATA_DIRECTORY}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # Step 5: Save
    # Persist the processed result as a final CSV output
    save = DockerOperator(
        task_id='save',
        image='save-output:latest',
        api_version='auto',
        docker_url=DOCKER_URL,
        environment={
            'INPUT_PATTERN': 'column_extended_data_*.json',
            'OUTPUT_FILENAME': 'final_output.csv',
            'DATA_DIRECTORY': DATA_DIRECTORY,
        },
        volumes=[f'{DATA_DIRECTORY}:{DATA_DIRECTORY}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # Define linear dependencies: load_and_modify -> reconciliation -> openmeteo_extension -> column_extension -> save
    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save