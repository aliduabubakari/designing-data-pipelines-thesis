from datetime import datetime
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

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
    start_date=days_ago(1),
    catchup=False,
    tags=['semantic_enrichment', 'batch', 'linear'],
) as dag:

    # Sensor to wait for input CSV files
    wait_for_input_files = FileSensor(
        task_id='wait_for_input_files',
        filepath='/app/data/*.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 1: Load CSV files and reshape into table-data representation
    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load_and_modify_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        command=[
            '--api-url', 'http://load-and-modify:3003/api/',
            '--input-pattern', '*.csv',
            '--output-pattern', 'table_data_{}.json',
            '--dataset-id', '2',
            '--date-column', 'Fecha_id',
            '--table-name', 'JOT_{}'
        ],
        environment={
            'DATA_DIRECTORY': '/app/data'
        },
        volumes=['/app/data:/app/data'],
        network_mode='bridge',
        docker_url='unix://var/run/docker.sock',
        retries=1,
    )

    # Sensor to wait for load_and_modify outputs
    wait_for_table_data = FileSensor(
        task_id='wait_for_table_data',
        filepath='/app/data/table_data_*.json',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 2: Reconcile values through reconciliation service
    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        command=[
            '--api-url', 'http://reconciliation:3000/api/reconciliation',
            '--reconciliator-id', '1',
            '--column-name', 'column_to_reconcile',
            '--input-pattern', 'table_data_*.json',
            '--output-pattern', 'reconciliated_data_{}.json'
        ],
        environment={
            'DATA_DIRECTORY': '/app/data'
        },
        volumes=['/app/data:/app/data'],
        network_mode='bridge',
        docker_url='unix://var/run/docker.sock',
        retries=1,
    )

    # Sensor to wait for reconciliation outputs
    wait_for_reconciliated_data = FileSensor(
        task_id='wait_for_reconciliated_data',
        filepath='/app/data/reconciliated_data_*.json',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 3: Enrich reconciled data with weather properties
    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo_extension_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        command=[
            '--api-url', 'http://openmeteo:3000/api/extension',
            '--extender-id', '1',
            '--properties', 'temperature,humidity',
            '--input-pattern', 'reconciliated_data_*.json',
            '--output-pattern', 'openmeteo_extended_data_{}.json'
        ],
        environment={
            'DATA_DIRECTORY': '/app/data'
        },
        volumes=['/app/data:/app/data'],
        network_mode='bridge',
        docker_url='unix://var/run/docker.sock',
        retries=1,
    )

    # Sensor to wait for openmeteo extension outputs
    wait_for_openmeteo_extended_data = FileSensor(
        task_id='wait_for_openmeteo_extended_data',
        filepath='/app/data/openmeteo_extended_data_*.json',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 4: Extend weather-enriched records with additional columns
    column_extension = DockerOperator(
        task_id='column_extension',
        image='column_extension_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        command=[
            '--api-url', 'http://column-extension:3000/api/extension',
            '--id-extender', '1',
            '--properties', 'property1,property2',
            '--input-pattern', 'openmeteo_extended_data_*.json',
            '--output-pattern', 'column_extended_data_{}.json'
        ],
        environment={
            'DATA_DIRECTORY': '/app/data'
        },
        volumes=['/app/data:/app/data'],
        network_mode='bridge',
        docker_url='unix://var/run/docker.sock',
        retries=1,
    )

    # Sensor to wait for column extension outputs
    wait_for_column_extended_data = FileSensor(
        task_id='wait_for_column_extended_data',
        filepath='/app/data/column_extended_data_*.json',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 5: Persist processed result as final CSV output
    save = DockerOperator(
        task_id='save',
        image='save_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        command=[
            '--input-pattern', 'column_extended_data_*.json',
            '--output-filename', 'final_output.csv',
            '--data-directory', '/app/data'
        ],
        environment={
            'DATA_DIRECTORY': '/app/data'
        },
        volumes=['/app/data:/app/data'],
        network_mode='bridge',
        docker_url='unix://var/run/docker.sock',
        retries=1,
    )

    # Define task dependencies
    wait_for_input_files >> load_and_modify
    load_and_modify >> wait_for_table_data
    wait_for_table_data >> reconciliation
    reconciliation >> wait_for_reconciliated_data
    wait_for_reconciliated_data >> openmeteo_extension
    openmeteo_extension >> wait_for_openmeteo_extended_data
    wait_for_openmeteo_extended_data >> column_extension
    column_extension >> wait_for_column_extended_data
    wait_for_column_extended_data >> save