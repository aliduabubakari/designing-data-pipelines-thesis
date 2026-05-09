from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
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
    tags=['semantic_enrichment'],
) as dag:

    start = DummyOperator(task_id='start')
    end = DummyOperator(task_id='end')

    wait_for_csv_files = FileSensor(
        task_id='wait_for_csv_files',
        filepath='/app/data/*.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    load_and_modify = DockerOperator(
        task_id='load_and_modify',
        image='load_and_modify_image',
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
        command='run',
        mounts=[
            {
                'Source': '/app/data',
                'Target': '/app/data',
                'Type': 'bind',
            }
        ],
        retries=1,
    )

    wait_for_table_data = FileSensor(
        task_id='wait_for_table_data',
        filepath='/app/data/table_data_*.json',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    reconciliation = DockerOperator(
        task_id='reconciliation',
        image='reconciliation_image',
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
        command='run',
        mounts=[
            {
                'Source': '/app/data',
                'Target': '/app/data',
                'Type': 'bind',
            }
        ],
        retries=1,
    )

    wait_for_reconciliated_data = FileSensor(
        task_id='wait_for_reconciliated_data',
        filepath='/app/data/reconciliated_data_*.json',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    openmeteo_extension = DockerOperator(
        task_id='openmeteo_extension',
        image='openmeteo_extension_image',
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
        command='run',
        mounts=[
            {
                'Source': '/app/data',
                'Target': '/app/data',
                'Type': 'bind',
            }
        ],
        retries=1,
    )

    wait_for_openmeteo_extended_data = FileSensor(
        task_id='wait_for_openmeteo_extended_data',
        filepath='/app/data/openmeteo_extended_data_*.json',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    column_extension = DockerOperator(
        task_id='column_extension',
        image='column_extension_image',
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
        command='run',
        mounts=[
            {
                'Source': '/app/data',
                'Target': '/app/data',
                'Type': 'bind',
            }
        ],
        retries=1,
    )

    wait_for_column_extended_data = FileSensor(
        task_id='wait_for_column_extended_data',
        filepath='/app/data/column_extended_data_*.json',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    save = DockerOperator(
        task_id='save',
        image='save_image',
        api_version='auto',
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        environment={
            'INPUT_PATTERN': 'column_extended_data_*.json',
            'OUTPUT_FILENAME': 'final_output.csv',
            'DATA_DIRECTORY': '/app/data',
        },
        command='run',
        mounts=[
            {
                'Source': '/app/data',
                'Target': '/app/data',
                'Type': 'bind',
            }
        ],
        retries=1,
    )

    start >> wait_for_csv_files >> load_and_modify
    load_and_modify >> wait_for_table_data >> reconciliation
    reconciliation >> wait_for_reconciliated_data >> openmeteo_extension
    openmeteo_extension >> wait_for_openmeteo_extended_data >> column_extension
    column_extension >> wait_for_column_extended_data >> save
    save >> end