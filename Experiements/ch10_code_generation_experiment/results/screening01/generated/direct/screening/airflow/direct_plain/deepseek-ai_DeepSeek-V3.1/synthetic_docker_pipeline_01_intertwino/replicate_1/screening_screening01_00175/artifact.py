from datetime import datetime
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'start_date': days_ago(1),
}

with DAG(
    'pipeline_execution_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['semantic_enrichment'],
) as dag:

    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='unknown_load_and_modify_image',  # Replace with actual image name
        command=[
            '--api_url', 'http://load-and-modify:3003/api/',
            '--input_pattern', '*.csv',
            '--output_pattern', 'table_data_{}.json',
            '--dataset_id', '2',
            '--date_column', 'Fecha_id',
            '--table_name', 'JOT_{}'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Assuming bridge network, adjust if needed
        mounts=[{'source': '/app/data', 'target': '/app/data', 'type': 'bind'}],
        auto_remove=True,
    )

    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='unknown_reconciliation_image',  # Replace with actual image name
        command=[
            '--api_url', 'http://reconciliation:3000/api/reconciliation',
            '--reconciliator_id', '1',
            '--column_name', 'column_to_reconcile',
            '--input_pattern', 'table_data_*.json',
            '--output_pattern', 'reconciliated_data_{}.json'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[{'source': '/app/data', 'target': '/app/data', 'type': 'bind'}],
        auto_remove=True,
    )

    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='unknown_openmeteo_image',  # Replace with actual image name
        command=[
            '--api_url', 'http://openmeteo:3000/api/extension',
            '--extender_id', '1',
            '--properties', 'temperature,humidity',
            '--input_pattern', 'reconciliated_data_*.json',
            '--output_pattern', 'openmeteo_extended_data_{}.json'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[{'source': '/app/data', 'target': '/app/data', 'type': 'bind'}],
        auto_remove=True,
    )

    column_extension = DockerOperator(
        task_id='column_extension',
        image='unknown_column_extension_image',  # Replace with actual image name
        command=[
            '--api_url', 'http://column-extension:3000/api/extension',
            '--id_extender', '1',
            '--properties', 'property1,property2',
            '--input_pattern', 'openmeteo_extended_data_*.json',
            '--output_pattern', 'column_extended_data_{}.json'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[{'source': '/app/data', 'target': '/app/data', 'type': 'bind'}],
        auto_remove=True,
    )

    save = DockerOperator(
        task_id='save',
        image='unknown_save_image',  # Replace with actual image name
        command=[
            '--input_pattern', 'column_extended_data_*.json',
            '--output_filename', 'final_output.csv',
            '--data_directory', '/app/data'
        ],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        mounts=[{'source': '/app/data', 'target': '/app/data', 'type': 'bind'}],
        auto_remove=True,
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save