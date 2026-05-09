"""
Procurement Supplier Validation Pipeline

Standardize supplier CSV data, reconcile supplier names against Wikidata entities,
and export an enriched validated supplier dataset.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.docker import DockerOperator
from docker.types import Mount

# Default arguments for all tasks
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Data directory configuration for file I/O
# Adjust HOST_DATA_DIR to match your environment's data location
HOST_DATA_DIR = "/data/procurement"
CONTAINER_DATA_DIR = "/data"


with DAG(
    dag_id="procurement_supplier_validation_pipeline",
    default_args=default_args,
    description="Standardize supplier CSV data, reconcile supplier names against Wikidata entities, and export an enriched validated supplier dataset.",
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=["procurement", "supplier", "validation"],
) as dag:

    # Task 1: Load and modify suppliers
    # Ingests and standardizes supplier CSV data into structured JSON
    load_and_modify_suppliers = DockerOperator(
        task_id="load_and_modify_suppliers",
        image="procurement/supplier-loader:latest",
        command=[
            "--input_pattern", "suppliers.csv",
            "--output_pattern", "table_data_2.json",
            "--dataset_id", "2",
            "--table_name", "JOT_",
        ],
        environment={
            "INPUT_PATTERN": "suppliers.csv",
            "OUTPUT_PATTERN": "table_data_2.json",
            "DATASET_ID": "2",
            "TABLE_NAME": "JOT_",
        },
        mounts=[
            Mount(source=HOST_DATA_DIR, target=CONTAINER_DATA_DIR, type="bind"),
        ],
        working_dir=CONTAINER_DATA_DIR,
        docker_url="unix://var/run/docker.sock",
        auto_remove=True,
    )

    # Task 2: Reconcile supplier entities
    # Reconciles supplier names against Wikidata entities
    reconcile_supplier_entities = DockerOperator(
        task_id="reconcile_supplier_entities",
        image="procurement/entity-reconciler:latest",
        command=[
            "--input", "table_data_2.json",
            "--output", "reconciled_table_2.json",
            "--column_name", "supplier_name",
            "--reconciliator_id", "wikidataEntity",
            "--dataset_id", "2",
        ],
        environment={
            "INPUT_FILE": "table_data_2.json",
            "OUTPUT_FILE": "reconciled_table_2.json",
            "COLUMN_NAME": "supplier_name",
            "RECONCILIATOR_ID": "wikidataEntity",
            "DATASET_ID": "2",
        },
        mounts=[
            Mount(source=HOST_DATA_DIR, target=CONTAINER_DATA_DIR, type="bind"),
        ],
        working_dir=CONTAINER_DATA_DIR,
        docker_url="unix://var/run/docker.sock",
        auto_remove=True,
    )

    # Task 3: Save validated suppliers
    # Exports the enriched supplier data as CSV
    save_validated_suppliers = DockerOperator(
        task_id="save_validated_suppliers",
        image="procurement/supplier-exporter:latest",
        command=[
            "--input", "reconciled_table_2.json",
            "--output_filename", "enriched_data_2.csv",
            "--dataset_id", "2",
        ],
        environment={
            "INPUT_FILE": "reconciled_table_2.json",
            "OUTPUT_FILENAME": "enriched_data_2.csv",
            "DATASET_ID": "2",
        },
        mounts=[
            Mount(source=HOST_DATA_DIR, target=CONTAINER_DATA_DIR, type="bind"),
        ],
        working_dir=CONTAINER_DATA_DIR,
        docker_url="unix://var/run/docker.sock",
        auto_remove=True,
    )

    # Define task dependencies (linear topology)
    # load_and_modify_suppliers -> reconcile_supplier_entities -> save_validated_suppliers
    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers