from airflow import DAG
from airflow.operators.docker import DockerOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'pipeline_execution_dag',
    default_args=default_args,
    description='Containerized Semantic Enrichment Pipeline',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['semantic_enrichment'],
) as dag:

    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='unknown_load_and_modify_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        environment={
            'API_URL': 'http://load-and-modify:3003/api/',
            'INPUT_PATTERN': '*.csv',
            'OUTPUT_PATTERN': 'table_data_{}.json',
            'DATASET_ID': '2',
            'DATE_COLUMN': 'Fecha_id',
            'TABLE_NAME': 'JOT_{}'
        },
        volumes=['/app/data:/app/data'],
        command='run_load_and_modify',  # Replace with actual command
        retries=1,
    )

    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='unknown_reconciliation_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        environment={
            'API_URL': 'http://reconciliation:3000/api/reconciliation',
            'RECONCILIATOR_ID': '1',
            'COLUMN_NAME': 'column_to_reconcile',
            'INPUT_PATTERN': 'table_data_*.json',
            'OUTPUT_PATTERN': 'reconciliated_data_{}.json'
        },
        volumes=['/app/data:/app/data'],
        command='run_reconciliation',  # Replace with actual command
        retries=1,
    )

    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='unknown_openmeteo_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        environment={
            'API_URL': 'http://openmeteo:3000/api/extension',
            'EXTENDER_ID': '1',
            'PROPERTIES': 'temperature,humidity',
            'INPUT_PATTERN': 'reconciliated_data_*.json',
            'OUTPUT_PATTERN': 'openmeteo_extended_data_{}.json'
        },
        volumes=['/app/data:/app/data'],
        command='run_openmeteo_extension',  # Replace with actual command
        retries=1,
    )

    column_extension = DockerOperator(
        task_id='column_extension',
        image='unknown_column_extension_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        environment={
            'API_URL': 'http://column-extension:3000/api/extension',
            'ID_EXTENDER': '1',
            'PROPERTIES': 'property1,property2',
            'INPUT_PATTERN': 'openmeteo_extended_data_*.json',
            'OUTPUT_PATTERN': 'column_extended_data_{}.json'
        },
        volumes=['/app/data:/app/data'],
        command='run_column_extension',  # Replace with actual command
        retries=1,
    )

    save = DockerOperator(
        task_id='save',
        image='unknown_save_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        environment={
            'INPUT_PATTERN': 'column_extended_data_*.json',
            'OUTPUT_FILENAME': 'final_output.csv',
            'DATA_DIRECTORY': '/app/data'
        },
        volumes=['/app/data:/app/data'],
        command='run_save',  # Replace with actual command
        retries=1,
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save