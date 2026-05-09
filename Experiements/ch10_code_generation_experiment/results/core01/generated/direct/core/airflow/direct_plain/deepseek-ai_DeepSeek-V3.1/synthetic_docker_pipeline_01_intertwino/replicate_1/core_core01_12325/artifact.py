from datetime import datetime
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.dummy import DummyOperator

default_args = {
    'owner': 'airflow',
    'retries': 1,
}

with DAG(
    dag_id='pipeline_execution_dag',
    default_args=default_args,
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['semantic_enrichment'],
) as dag:
    
    start = DummyOperator(task_id='start')
    
    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='unknown_load_and_modify_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        command=[
            '--api_url', 'http://load-and-modify:3003/api/',
            '--input_pattern', '*.csv',
            '--output_pattern', 'table_data_{}.json',
            '--dataset_id', '2',
            '--date_column', 'Fecha_id',
            '--table_name', 'JOT_{}'
        ],
        volumes=['/app/data:/app/data'],  # Mount shared data directory
        retries=1,
    )
    
    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='unknown_reconciliation_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        command=[
            '--api_url', 'http://reconciliation:3000/api/reconciliation',
            '--reconciliator_id', '1',
            '--column_name', 'column_to_reconcile',
            '--input_pattern', 'table_data_*.json',
            '--output_pattern', 'reconciliated_data_{}.json'
        ],
        volumes=['/app/data:/app/data'],  # Mount shared data directory
        retries=1,
    )
    
    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='unknown_openmeteo_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        command=[
            '--api_url', 'http://openmeteo:3000/api/extension',
            '--extender_id', '1',
            '--properties', 'temperature,humidity',
            '--input_pattern', 'reconciliated_data_*.json',
            '--output_pattern', 'openmeteo_extended_data_{}.json'
        ],
        volumes=['/app/data:/app/data'],  # Mount shared data directory
        retries=1,
    )
    
    column_extension = DockerOperator(
        task_id='column_extension',
        image='unknown_column_extension_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        command=[
            '--api_url', 'http://column-extension:3000/api/extension',
            '--id_extender', '1',
            '--properties', 'property1,property2',
            '--input_pattern', 'openmeteo_extended_data_*.json',
            '--output_pattern', 'column_extended_data_{}.json'
        ],
        volumes=['/app/data:/app/data'],  # Mount shared data directory
        retries=1,
    )
    
    save = DockerOperator(
        task_id='save',
        image='unknown_save_image',  # Replace with actual image name
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Replace with actual network if needed
        command=[
            '--input_pattern', 'column_extended_data_*.json',
            '--output_filename', 'final_output.csv',
            '--data_directory', '/app/data'
        ],
        volumes=['/app/data:/app/data'],  # Mount shared data directory
        retries=1,
    )
    
    end = DummyOperator(task_id='end')
    
    start >> load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save >> end