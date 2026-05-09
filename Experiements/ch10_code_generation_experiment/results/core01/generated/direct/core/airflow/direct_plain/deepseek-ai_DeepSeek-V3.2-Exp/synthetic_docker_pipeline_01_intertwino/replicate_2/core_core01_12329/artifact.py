from airflow import DAG
from airflow.operators.python import BranchPythonOperator
from airflow.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago
from airflow.exceptions import AirflowSkipException
import os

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
    tags=['semantic_enrichment'],
) as dag:

    shared_data_dir = '/app/data'
    docker_url = 'unix://var/run/docker.sock'

    # Step 1: load_and_modify
    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load_and_modify_image',  # Placeholder image name
        api_version='auto',
        auto_remove=True,
        docker_url=docker_url,
        network_mode='bridge',  # Assumed network
        environment={
            'API_URL': 'http://load-and-modify:3003/api/',
            'INPUT_PATTERN': '*.csv',
            'OUTPUT_PATTERN': 'table_data_{}.json',
            'DATASET_ID': '2',
            'DATE_COLUMN': 'Fecha_id',
            'TABLE_NAME': 'JOT_{}',
            'DATA_DIRECTORY': shared_data_dir,
        },
        command='run_load_and_modify',  # Placeholder command
        mounts=[
            {
                'source': shared_data_dir,
                'target': shared_data_dir,
                'type': 'bind'
            }
        ],
        retries=1,
    )

    # Sensor for load_and_modify outputs
    table_data_sensor = FileSensor(
        task_id='sense_table_data_files',
        filepath=os.path.join(shared_data_dir, 'table_data_*.json'),
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 2: reconciliation
    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation_image',  # Placeholder image name
        api_version='auto',
        auto_remove=True,
        docker_url=docker_url,
        network_mode='bridge',
        environment={
            'API_URL': 'http://reconciliation:3000/api/reconciliation',
            'RECONCILIATOR_ID': '1',
            'COLUMN_NAME': 'column_to_reconcile',
            'INPUT_PATTERN': 'table_data_*.json',
            'OUTPUT_PATTERN': 'reconciliated_data_{}.json',
            'DATA_DIRECTORY': shared_data_dir,
        },
        command='run_reconciliation',  # Placeholder command
        mounts=[
            {
                'source': shared_data_dir,
                'target': shared_data_dir,
                'type': 'bind'
            }
        ],
        retries=1,
    )

    # Sensor for reconciliation outputs
    reconciliated_data_sensor = FileSensor(
        task_id='sense_reconciliated_data_files',
        filepath=os.path.join(shared_data_dir, 'reconciliated_data_*.json'),
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 3: openmeteo_extension
    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo_extension_image',  # Placeholder image name
        api_version='auto',
        auto_remove=True,
        docker_url=docker_url,
        network_mode='bridge',
        environment={
            'API_URL': 'http://openmeteo:3000/api/extension',
            'EXTENDER_ID': '1',
            'PROPERTIES': 'temperature,humidity',
            'INPUT_PATTERN': 'reconciliated_data_*.json',
            'OUTPUT_PATTERN': 'openmeteo_extended_data_{}.json',
            'DATA_DIRECTORY': shared_data_dir,
        },
        command='run_openmeteo_extension',  # Placeholder command
        mounts=[
            {
                'source': shared_data_dir,
                'target': shared_data_dir,
                'type': 'bind'
            }
        ],
        retries=1,
    )

    # Sensor for openmeteo_extension outputs
    openmeteo_extended_data_sensor = FileSensor(
        task_id='sense_openmeteo_extended_data_files',
        filepath=os.path.join(shared_data_dir, 'openmeteo_extended_data_*.json'),
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 4: column_extension
    column_extension = DockerOperator(
        task_id='column_extension',
        image='column_extension_image',  # Placeholder image name
        api_version='auto',
        auto_remove=True,
        docker_url=docker_url,
        network_mode='bridge',
        environment={
            'API_URL': 'http://column-extension:3000/api/extension',
            'ID_EXTENDER': '1',
            'PROPERTIES': 'property1,property2',
            'INPUT_PATTERN': 'openmeteo_extended_data_*.json',
            'OUTPUT_PATTERN': 'column_extended_data_{}.json',
            'DATA_DIRECTORY': shared_data_dir,
        },
        command='run_column_extension',  # Placeholder command
        mounts=[
            {
                'source': shared_data_dir,
                'target': shared_data_dir,
                'type': 'bind'
            }
        ],
        retries=1,
    )

    # Sensor for column_extension outputs
    column_extended_data_sensor = FileSensor(
        task_id='sense_column_extended_data_files',
        filepath=os.path.join(shared_data_dir, 'column_extended_data_*.json'),
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 5: save
    save = DockerOperator(
        task_id='save',
        image='save_image',  # Placeholder image name
        api_version='auto',
        auto_remove=True,
        docker_url=docker_url,
        network_mode='bridge',
        environment={
            'INPUT_PATTERN': 'column_extended_data_*.json',
            'OUTPUT_FILENAME': 'final_output.csv',
            'DATA_DIRECTORY': shared_data_dir,
        },
        command='run_save',  # Placeholder command
        mounts=[
            {
                'source': shared_data_dir,
                'target': shared_data_dir,
                'type': 'bind'
            }
        ],
        retries=1,
    )

    # Define dependencies
    load_and_modify >> table_data_sensor >> reconciliation
    reconciliation >> reconciliated_data_sensor >> openmeteo_extension
    openmeteo_extension >> openmeteo_extended_data_sensor >> column_extension
    column_extension >> column_extended_data_sensor >> save