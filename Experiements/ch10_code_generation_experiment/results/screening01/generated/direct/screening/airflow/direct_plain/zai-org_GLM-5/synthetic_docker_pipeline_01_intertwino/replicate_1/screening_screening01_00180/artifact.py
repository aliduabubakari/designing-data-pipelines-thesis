"""
Containerized Semantic Enrichment Pipeline DAG
Pipeline ID: synthetic_docker_pipeline_01_intertwino
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

DATA_MOUNT = Mount(source='/app/data', target='/app/data', type='bind')

with DAG(
    dag_id='pipeline_execution_dag',
    default_args=default_args,
    description='Containerized Semantic Enrichment Pipeline',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['semantic_enrichment', 'docker'],
) as dag:

    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load-and-modify:latest',
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mounts=[DATA_MOUNT],
        environment={
            'API_URL': 'http://load-and-modify:3003/api/',
            'INPUT_PATTERN': '*.csv',
            'OUTPUT_PATTERN': 'table_data_{}.json',
            'DATASET_ID': '2',
            'DATE_COLUMN': 'Fecha_id',
            'TABLE_NAME': 'JOT_{}',
        },
    )

    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation:latest',
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mounts=[DATA_MOUNT],
        environment={
            'API_URL': 'http://reconciliation:3000/api/reconciliation',
            'RECONCILIATOR_ID': '1',
            'COLUMN_NAME': 'column_to_reconcile',
            'INPUT_PATTERN': 'table_data_*.json',
            'OUTPUT_PATTERN': 'reconciliated_data_{}.json',
        },
    )

    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo-extension:latest',
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mounts=[DATA_MOUNT],
        environment={
            'API_URL': 'http://openmeteo:3000/api/extension',
            'EXTENDER_ID': '1',
            'PROPERTIES': 'temperature,humidity',
            'INPUT_PATTERN': 'reconciliated_data_*.json',
            'OUTPUT_PATTERN': 'openmeteo_extended_data_{}.json',
        },
    )

    column_extension = DockerOperator(
        task_id='column_extension',
        image='column-extension:latest',
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mounts=[DATA_MOUNT],
        environment={
            'API_URL': 'http://column-extension:3000/api/extension',
            'ID_EXTENDER': '1',
            'PROPERTIES': 'property1,property2',
            'INPUT_PATTERN': 'openmeteo_extended_data_*.json',
            'OUTPUT_PATTERN': 'column_extended_data_{}.json',
        },
    )

    save = DockerOperator(
        task_id='save',
        image='save-output:latest',
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        mounts=[DATA_MOUNT],
        environment={
            'INPUT_PATTERN': 'column_extended_data_*.json',
            'OUTPUT_FILENAME': 'final_output.csv',
            'DATA_DIRECTORY': '/app/data',
        },
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save