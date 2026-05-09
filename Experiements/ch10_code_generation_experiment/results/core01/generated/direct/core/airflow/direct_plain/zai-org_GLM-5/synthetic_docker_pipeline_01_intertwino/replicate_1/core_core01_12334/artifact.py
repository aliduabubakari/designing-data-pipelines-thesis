"""
Containerized Semantic Enrichment Pipeline DAG
Pipeline ID: synthetic_docker_pipeline_01_intertwino
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.docker import DockerOperator
from docker.types import Mount

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Shared mount configuration for data directory
DATA_MOUNTS = [
    Mount(source='/app/data', target='/app/data', type='bind'),
]

with DAG(
    dag_id='pipeline_execution_dag',
    default_args=default_args,
    description='Containerized Semantic Enrichment Pipeline',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=['semantic_enrichment', 'docker', 'batch'],
) as dag:

    # Step 1: Load and Modify - Load CSV files and reshape into table-data representation
    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='semt/load-and-modify:latest',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        mounts=DATA_MOUNTS,
        environment={
            'API_URL': 'http://load-and-modify:3003/api/',
            'INPUT_PATTERN': '*.csv',
            'OUTPUT_PATTERN': 'table_data_{}.json',
            'DATASET_ID': '2',
            'DATE_COLUMN': 'Fecha_id',
            'TABLE_NAME': 'JOT_{}',
        },
        network_mode='bridge',
        auto_remove=True,
    )

    # Step 2: Reconciliation - Reconcile values through reconciliation service
    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='semt/reconciliation:latest',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        mounts=DATA_MOUNTS,
        environment={
            'API_URL': 'http://reconciliation:3000/api/reconciliation',
            'RECONCILIATOR_ID': '1',
            'COLUMN_NAME': 'column_to_reconcile',
            'INPUT_PATTERN': 'table_data_*.json',
            'OUTPUT_PATTERN': 'reconciliated_data_{}.json',
        },
        network_mode='bridge',
        auto_remove=True,
    )

    # Step 3: OpenMeteo Extension - Enrich reconciled data with weather properties
    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='semt/openmeteo-extension:latest',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        mounts=DATA_MOUNTS,
        environment={
            'API_URL': 'http://openmeteo:3000/api/extension',
            'EXTENDER_ID': '1',
            'PROPERTIES': 'temperature,humidity',
            'INPUT_PATTERN': 'reconciliated_data_*.json',
            'OUTPUT_PATTERN': 'openmeteo_extended_data_{}.json',
        },
        network_mode='bridge',
        auto_remove=True,
    )

    # Step 4: Column Extension - Extend weather-enriched records with additional columns
    column_extension = DockerOperator(
        task_id='column_extension',
        image='semt/column-extension:latest',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        mounts=DATA_MOUNTS,
        environment={
            'API_URL': 'http://column-extension:3000/api/extension',
            'ID_EXTENDER': '1',
            'PROPERTIES': 'property1,property2',
            'INPUT_PATTERN': 'openmeteo_extended_data_*.json',
            'OUTPUT_PATTERN': 'column_extended_data_{}.json',
        },
        network_mode='bridge',
        auto_remove=True,
    )

    # Step 5: Save - Persist processed result as final CSV output
    save = DockerOperator(
        task_id='save',
        image='semt/save:latest',
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        mounts=DATA_MOUNTS,
        environment={
            'INPUT_PATTERN': 'column_extended_data_*.json',
            'OUTPUT_FILENAME': 'final_output.csv',
            'DATA_DIRECTORY': '/app/data',
        },
        network_mode='bridge',
        auto_remove=True,
    )

    # Define linear dependencies: load_and_modify -> reconciliation -> openmeteo_extension -> column_extension -> save
    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save