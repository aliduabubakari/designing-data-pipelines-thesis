import os
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.docker_operator import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

with DAG(
    dag_id='pipeline_execution_dag',
    default_args=default_args,
    description='Containerized Semantic Enrichment Pipeline',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['semantic_enrichment', 'batch', 'linear'],
) as dag:

    # File sensors for input files
    input_csv_sensor = FileSensor(
        task_id='input_csv_sensor',
        filepath='/app/data/*.csv',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Task 1: load_and_modify
    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load_and_modify_image',  # Placeholder - update with actual image
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        environment={
            'API_URL': 'http://load-and-modify:3003/api/',
            'INPUT_PATTERN': '*.csv',
            'OUTPUT_PATTERN': 'table_data_{}.json',
            'DATASET_ID': '2',
            'DATE_COLUMN': 'Fecha_id',
            'TABLE_NAME': 'JOT_{}',
        },
        volumes=['/app/data:/app/data'],
        command='run_load_and_modify',
    )

    # Sensor for load_and_modify outputs
    table_data_sensor = FileSensor(
        task_id='table_data_sensor',
        filepath='/app/data/table_data_*.json',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Task 2: reconciliation
    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation_image',  # Placeholder - update with actual image
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        environment={
            'API_URL': 'http://reconciliation:3000/api/reconciliation',
            'RECONCILIATOR_ID': '1',
            'COLUMN_NAME': 'column_to_reconcile',
            'INPUT_PATTERN': 'table_data_*.json',
            'OUTPUT_PATTERN': 'reconciliated_data_{}.json',
        },
        volumes=['/app/data:/app/data'],
        command='run_reconciliation',
    )

    # Sensor for reconciliation outputs
    reconciliated_data_sensor = FileSensor(
        task_id='reconciliated_data_sensor',
        filepath='/app/data/reconciliated_data_*.json',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Task 3: openmeteo_extension
    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo_extension_image',  # Placeholder - update with actual image
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        environment={
            'API_URL': 'http://openmeteo:3000/api/extension',
            'EXTENDER_ID': '1',
            'PROPERTIES': 'temperature,humidity',
            'INPUT_PATTERN': 'reconciliated_data_*.json',
            'OUTPUT_PATTERN': 'openmeteo_extended_data_{}.json',
        },
        volumes=['/app/data:/app/data'],
        command='run_openmeteo_extension',
    )

    # Sensor for openmeteo_extension outputs
    openmeteo_extended_data_sensor = FileSensor(
        task_id='openmeteo_extended_data_sensor',
        filepath='/app/data/openmeteo_extended_data_*.json',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Task 4: column_extension
    column_extension = DockerOperator(
        task_id='column_extension',
        image='column_extension_image',  # Placeholder - update with actual image
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        environment={
            'API_URL': 'http://column-extension:3000/api/extension',
            'ID_EXTENDER': '1',
            'PROPERTIES': 'property1,property2',
            'INPUT_PATTERN': 'openmeteo_extended_data_*.json',
            'OUTPUT_PATTERN': 'column_extended_data_{}.json',
        },
        volumes=['/app/data:/app/data'],
        command='run_column_extension',
    )

    # Sensor for column_extension outputs
    column_extended_data_sensor = FileSensor(
        task_id='column_extended_data_sensor',
        filepath='/app/data/column_extended_data_*.json',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Task 5: save
    save = DockerOperator(
        task_id='save',
        image='save_image',  # Placeholder - update with actual image
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        environment={
            'INPUT_PATTERN': 'column_extended_data_*.json',
            'OUTPUT_FILENAME': 'final_output.csv',
            'DATA_DIRECTORY': '/app/data',
        },
        volumes=['/app/data:/app/data'],
        command='run_save',
    )

    # Set up dependencies
    input_csv_sensor >> load_and_modify
    load_and_modify >> table_data_sensor >> reconciliation
    reconciliation >> reconciliated_data_sensor >> openmeteo_extension
    openmeteo_extension >> openmeteo_extended_data_sensor >> column_extension
    column_extension >> column_extended_data_sensor >> save