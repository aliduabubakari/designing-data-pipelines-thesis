from datetime import datetime
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'semantic_enrichment',
    'depends_on_past': False,
    'retries': 1,
}

# Constants derived from the pipeline description
DATA_DIR = '/app/data'
DOCKER_CONN_ID = 'docker_default'  # Assuming a connection is configured for the docker socket

with DAG(
    dag_id='pipeline_execution_dag',
    default_args=default_args,
    description='Execute a linear containerized enrichment workflow that loads CSV files, reconciles values, enriches with OpenMeteo weather properties, extends columns, and saves a final CSV output.',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['semantic_enrichment', 'synthetic_docker_pipeline_01_intertwino'],
) as dag:

    start = EmptyOperator(task_id='start_pipeline')

    # 1. load_and_modify
    # Mechanism: container_run
    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load-and-modify-service:latest',  # Placeholder image name
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        command=[
            'python', 'main.py',
            '--api_url', 'http://load-and-modify:3003/api/',
            '--input_pattern', '*.csv',
            '--output_pattern', 'table_data_{}.json',
            '--dataset_id', '2',
            '--date_column', 'Fecha_id',
            '--table_name', 'JOT_{}'
        ],
        mounts=[
            {'Source': DATA_DIR, 'Target': DATA_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True
    )

    # 2. reconciliation
    # Mechanism: container_run
    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation-service:latest',  # Placeholder image name
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        command=[
            'python', 'main.py',
            '--api_url', 'http://reconciliation:3000/api/reconciliation',
            '--reconciliator_id', '1',
            '--column_name', 'column_to_reconcile',
            '--input_pattern', 'table_data_*.json',
            '--output_pattern', 'reconciliated_data_{}.json'
        ],
        mounts=[
            {'Source': DATA_DIR, 'Target': DATA_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True
    )

    # 3. openmeteo_extension
    # Mechanism: container_run
    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo-extension-service:latest',  # Placeholder image name
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        command=[
            'python', 'main.py',
            '--api_url', 'http://openmeteo:3000/api/extension',
            '--extender_id', '1',
            '--properties', 'temperature,humidity',
            '--input_pattern', 'reconciliated_data_*.json',
            '--output_pattern', 'openmeteo_extended_data_{}.json'
        ],
        mounts=[
            {'Source': DATA_DIR, 'Target': DATA_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True
    )

    # 4. column_extension
    # Mechanism: container_run
    column_extension = DockerOperator(
        task_id='column_extension',
        image='column-extension-service:latest',  # Placeholder image name
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        command=[
            'python', 'main.py',
            '--api_url', 'http://column-extension:3000/api/extension',
            '--id_extender', '1',
            '--properties', 'property1,property2',
            '--input_pattern', 'openmeteo_extended_data_*.json',
            '--output_pattern', 'column_extended_data_{}.json'
        ],
        mounts=[
            {'Source': DATA_DIR, 'Target': DATA_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True
    )

    # 5. save
    # Mechanism: container_run
    save = DockerOperator(
        task_id='save',
        image='save-service:latest',  # Placeholder image name
        api_version='auto',
        docker_url='unix://var/run/docker.sock',
        command=[
            'python', 'main.py',
            '--input_pattern', 'column_extended_data_*.json',
            '--output_filename', 'final_output.csv',
            '--data_directory', DATA_DIR
        ],
        mounts=[
            {'Source': DATA_DIR, 'Target': DATA_DIR, 'Type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True
    )

    end = EmptyOperator(task_id='end_pipeline')

    # Explicit Dependencies
    start >> load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save >> end