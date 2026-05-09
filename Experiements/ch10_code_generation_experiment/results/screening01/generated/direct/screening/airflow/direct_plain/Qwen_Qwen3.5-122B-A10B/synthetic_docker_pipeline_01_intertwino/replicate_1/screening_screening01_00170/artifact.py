from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='pipeline_execution_dag',
    default_args=default_args,
    description='Containerized Semantic Enrichment Pipeline',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['sem-enrichment', 'docker'],
) as dag:

    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='sem-enrichment/load-and-modify:latest',
        command=[
            '--api-url', 'http://load-and-modify:3003/api/',
            '--input-pattern', '*.csv',
            '--output-pattern', 'table_data_{}.json',
            '--dataset-id', '2',
            '--date-column', 'Fecha_id',
            '--table-name', 'JOT_{}'
        ],
        volumes={'/app/data': {'bind': '/app/data', 'mode': 'rw'}},
        network_mode='bridge',
        docker_conn_id='docker_default',
    )

    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='sem-enrichment/reconciliation:latest',
        command=[
            '--api-url', 'http://reconciliation:3000/api/reconciliation',
            '--reconciliator-id', '1',
            '--column-name', 'column_to_reconcile',
            '--input-pattern', 'table_data_*.json',
            '--output-pattern', 'reconciliated_data_{}.json'
        ],
        volumes={'/app/data': {'bind': '/app/data', 'mode': 'rw'}},
        network_mode='bridge',
        docker_conn_id='docker_default',
    )

    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='sem-enrichment/openmeteo-extension:latest',
        command=[
            '--api-url', 'http://openmeteo:3000/api/extension',
            '--extender-id', '1',
            '--properties', 'temperature,humidity',
            '--input-pattern', 'reconciliated_data_*.json',
            '--output-pattern', 'openmeteo_extended_data_{}.json'
        ],
        volumes={'/app/data': {'bind': '/app/data', 'mode': 'rw'}},
        network_mode='bridge',
        docker_conn_id='docker_default',
    )

    column_extension = DockerOperator(
        task_id='column_extension',
        image='sem-enrichment/column-extension:latest',
        command=[
            '--api-url', 'http://column-extension:3000/api/extension',
            '--id-extender', '1',
            '--properties', 'property1,property2',
            '--input-pattern', 'openmeteo_extended_data_*.json',
            '--output-pattern', 'column_extended_data_{}.json'
        ],
        volumes={'/app/data': {'bind': '/app/data', 'mode': 'rw'}},
        network_mode='bridge',
        docker_conn_id='docker_default',
    )

    save = DockerOperator(
        task_id='save',
        image='sem-enrichment/save:latest',
        command=[
            '--input-pattern', 'column_extended_data_*.json',
            '--output-filename', 'final_output.csv',
            '--data-directory', '/app/data'
        ],
        volumes={'/app/data': {'bind': '/app/data', 'mode': 'rw'}},
        network_mode='bridge',
        docker_conn_id='docker_default',
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save