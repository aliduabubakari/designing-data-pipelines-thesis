from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Shared configuration for Docker containers
DOCKER_NETWORK = 'airflow_network'
DATA_MOUNT = '/app/data'

with DAG(
    dag_id='synthetic_docker_pipeline_01_intertwino',
    default_args=default_args,
    description='Containerized Semantic Enrichment Pipeline',
    schedule_interval=None,
    catchup=False,
    tags=['semantic_enrichment', 'batch'],
) as dag:

    # 1. Load and Modify
    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load-and-modify-image:latest',  # Image name assumed based on step name
        command='run',
        environment={
            'api_url': 'http://load-and-modify:3003/api/',
            'input_pattern': '*.csv',
            'output_pattern': 'table_data_{}.json',
            'dataset_id': '2',
            'date_column': 'Fecha_id',
            'table_name': 'JOT_{}',
        },
        mounts=[{
            'source': '/host/app/data',
            'target': DATA_MOUNT,
            'type': 'bind'
        }],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # 2. Reconciliation
    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation-image:latest',
        command='run',
        environment={
            'api_url': 'http://reconciliation:3000/api/reconciliation',
            'reconciliator_id': '1',
            'column_name': 'column_to_reconcile',
            'input_pattern': 'table_data_*.json',
            'output_pattern': 'reconciliated_data_{}.json',
        },
        mounts=[{
            'source': '/host/app/data',
            'target': DATA_MOUNT,
            'type': 'bind'
        }],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # 3. OpenMeteo Extension
    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo-extension-image:latest',
        command='run',
        environment={
            'api_url': 'http://openmeteo:3000/api/extension',
            'extender_id': '1',
            'properties': 'temperature,humidity',
            'input_pattern': 'reconciliated_data_*.json',
            'output_pattern': 'openmeteo_extended_data_{}.json',
        },
        mounts=[{
            'source': '/host/app/data',
            'target': DATA_MOUNT,
            'type': 'bind'
        }],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # 4. Column Extension
    column_extension = DockerOperator(
        task_id='column_extension',
        image='column-extension-image:latest',
        command='run',
        environment={
            'api_url': 'http://column-extension:3000/api/extension',
            'id_extender': '1',
            'properties': 'property1,property2',
            'input_pattern': 'openmeteo_extended_data_*.json',
            'output_pattern': 'column_extended_data_{}.json',
        },
        mounts=[{
            'source': '/host/app/data',
            'target': DATA_MOUNT,
            'type': 'bind'
        }],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # 5. Save
    save = DockerOperator(
        task_id='save',
        image='save-image:latest',
        command='run',
        environment={
            'input_pattern': 'column_extended_data_*.json',
            'output_filename': 'final_output.csv',
            'data_directory': DATA_MOUNT,
        },
        mounts=[{
            'source': '/host/app/data',
            'target': DATA_MOUNT,
            'type': 'bind'
        }],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # Linear Topology
    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save