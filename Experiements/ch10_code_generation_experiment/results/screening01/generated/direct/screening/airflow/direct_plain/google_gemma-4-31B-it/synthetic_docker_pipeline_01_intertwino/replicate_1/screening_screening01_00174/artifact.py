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

# DAG Definition
with DAG(
    dag_id='synthetic_docker_pipeline_01_intertwino',
    default_args=default_args,
    description='Containerized Semantic Enrichment Pipeline',
    schedule_interval=None,
    catchup=False,
    tags=['semantic_enrichment', 'batch'],
) as dag:

    # Shared configuration for Docker operators
    # Since image names were not provided, we use placeholders based on the step names
    DOCKER_NETWORK = 'airflow_network'
    DATA_MOUNT = '/app/data:/app/data'

    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load-and-modify-service:latest',
        command='python main.py',
        environment={
            'api_url': 'http://load-and-modify:3003/api/',
            'input_pattern': '*.csv',
            'output_pattern': 'table_data_{}.json',
            'dataset_id': '2',
            'date_column': 'Fecha_id',
            'table_name': 'JOT_{}',
        },
        mounts=[DATA_MOUNT],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation-service:latest',
        command='python main.py',
        environment={
            'api_url': 'http://reconciliation:3000/api/reconciliation',
            'reconciliator_id': '1',
            'column_name': 'column_to_reconcile',
            'input_pattern': 'table_data_*.json',
            'output_pattern': 'reconciliated_data_{}.json',
        },
        mounts=[DATA_MOUNT],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo-extension-service:latest',
        command='python main.py',
        environment={
            'api_url': 'http://openmeteo:3000/api/extension',
            'extender_id': '1',
            'properties': 'temperature,humidity',
            'input_pattern': 'reconciliated_data_*.json',
            'output_pattern': 'openmeteo_extended_data_{}.json',
        },
        mounts=[DATA_MOUNT],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    column_extension = DockerOperator(
        task_id='column_extension',
        image='column-extension-service:latest',
        command='python main.py',
        environment={
            'api_url': 'http://column-extension:3000/api/extension',
            'id_extender': '1',
            'properties': 'property1,property2',
            'input_pattern': 'openmeteo_extended_data_*.json',
            'output_pattern': 'column_extended_data_{}.json',
        },
        mounts=[DATA_MOUNT],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    save = DockerOperator(
        task_id='save',
        image='save-service:latest',
        command='python main.py',
        environment={
            'input_pattern': 'column_extended_data_*.json',
            'output_filename': 'final_output.csv',
            'data_directory': '/app/data',
        },
        mounts=[DATA_MOUNT],
        network_mode=DOCKER_NETWORK,
        auto_remove=True,
    )

    # Linear Topology
    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save