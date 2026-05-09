"""
Procurement Supplier Validation Pipeline

This DAG standardizes supplier CSV data, reconciles supplier names against 
Wikidata entities, and exports an enriched validated supplier dataset.
"""

from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

# Configuration constants
DATA_DIR = '/opt/airflow/data'  # Host directory for data file I/O
DOCKER_IMAGE_PREFIX = 'procurement'  # Container image name prefix

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    default_args=default_args,
    schedule_interval=None,  # Manual execution
    catchup=False,
    description='Standardize supplier CSV data, reconcile supplier names against Wikidata entities, and export an enriched validated supplier dataset.',
    tags=['procurement', 'supplier_validation', 'v1'],
) as dag:

    # Common mount for data files between host and containers
    data_mount = Mount(
        source=DATA_DIR,
        target='/data',
        type='bind',
    )

    # Task 1: Load and modify suppliers
    # Ingests and standardizes supplier CSV data into structured JSON
    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image=f'{DOCKER_IMAGE_PREFIX}/supplier-loader:latest',
        command=[
            '--input_pattern', '/data/suppliers.csv',
            '--output_pattern', '/data/table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_',
        ],
        mounts=[data_mount],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Task 2: Reconcile supplier entities
    # Reconciles supplier names against Wikidata entities via reconciliation service
    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image=f'{DOCKER_IMAGE_PREFIX}/entity-reconciler:latest',
        command=[
            '--input', '/data/table_data_2.json',
            '--output', '/data/reconciled_table_2.json',
            '--column_name', 'supplier_name',
            '--reconciliator_id', 'wikidataEntity',
            '--dataset_id', '2',
        ],
        mounts=[data_mount],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',  # Network access required for Wikidata reconciliation service
        auto_remove=True,
    )

    # Task 3: Save validated suppliers
    # Exports the enriched supplier data as CSV
    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image=f'{DOCKER_IMAGE_PREFIX}/data-exporter:latest',
        command=[
            '--input', '/data/reconciled_table_2.json',
            '--output_filename', '/data/enriched_data_2.csv',
            '--dataset_id', '2',
        ],
        mounts=[data_mount],
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        auto_remove=True,
    )

    # Define linear dependency chain: load -> reconcile -> save
    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers