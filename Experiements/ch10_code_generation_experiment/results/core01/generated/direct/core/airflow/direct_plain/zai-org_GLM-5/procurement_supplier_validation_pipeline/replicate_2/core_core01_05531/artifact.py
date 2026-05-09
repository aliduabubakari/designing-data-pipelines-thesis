"""
Procurement Supplier Validation Pipeline DAG

Standardize supplier CSV data, reconcile supplier names against Wikidata entities,
and export an enriched validated supplier dataset.
"""

import os
from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operator.docker import DockerOperator
from docker.types import Mount

# Configuration defaults - can be overridden via environment variables
DATA_VOLUME_PATH = os.getenv('DATA_VOLUME_PATH', '/tmp/airflow/procurement_data')
DOCKER_SOCKET = os.getenv('DOCKER_SOCKET', 'unix://var/run/docker.sock')
NETWORK_NAME = os.getenv('CONTAINER_NETWORK', 'bridge')

# Container images - configurable via environment variables
IMAGE_SUPPLIER_LOADER = os.getenv(
    'IMAGE_SUPPLIER_LOADER',
    'procurement/supplier-loader:latest'
)
IMAGE_ENTITY_RECONCILER = os.getenv(
    'IMAGE_ENTITY_RECONCILER',
    'procurement/entity-reconciler:latest'
)
IMAGE_DATA_EXPORTER = os.getenv(
    'IMAGE_DATA_EXPORTER',
    'procurement/data-exporter:latest'
)

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description=(
        'Standardize supplier CSV data, reconcile supplier names against '
        'Wikidata entities, and export an enriched validated supplier dataset.'
    ),
    tags=['procurement', 'supplier_validation', 'batch'],
) as dag:

    # Common volume mount for data file I/O
    data_mount = Mount(
        source=DATA_VOLUME_PATH,
        target='/data',
        type='bind',
    )

    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image=IMAGE_SUPPLIER_LOADER,
        command=[
            '--input_pattern', '/data/suppliers.csv',
            '--output_pattern', '/data/table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_',
        ],
        mounts=[data_mount],
        docker_url=DOCKER_SOCKET,
        network_mode=NETWORK_NAME,
        auto_remove=True,
        do_xcom_push=False,
    )

    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image=IMAGE_ENTITY_RECONCILER,
        command=[
            '--input', '/data/table_data_2.json',
            '--output', '/data/reconciled_table_2.json',
            '--column_name', 'supplier_name',
            '--reconciliator_id', 'wikidataEntity',
            '--dataset_id', '2',
        ],
        mounts=[data_mount],
        docker_url=DOCKER_SOCKET,
        network_mode=NETWORK_NAME,
        auto_remove=True,
        do_xcom_push=False,
    )

    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image=IMAGE_DATA_EXPORTER,
        command=[
            '--input', '/data/reconciled_table_2.json',
            '--output_filename', '/data/enriched_data_2.csv',
            '--dataset_id', '2',
        ],
        mounts=[data_mount],
        docker_url=DOCKER_SOCKET,
        network_mode=NETWORK_NAME,
        auto_remove=True,
        do_xcom_push=False,
    )

    # Define linear pipeline dependencies
    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers