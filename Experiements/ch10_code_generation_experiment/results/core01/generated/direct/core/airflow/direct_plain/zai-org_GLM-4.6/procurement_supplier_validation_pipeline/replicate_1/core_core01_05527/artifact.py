from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.task_group import TaskGroup

with DAG(
    dag_id="procurement_supplier_validation_pipeline",
    doc_md="""
    # Procurement Supplier Validation Pipeline
    
    Purpose: Standardize supplier CSV data, reconcile supplier names against Wikidata entities, 
    and export an enriched validated supplier dataset.
    """,
    schedule_interval=None,
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    tags=["procurement", "validation", "supplier"],
    default_args={
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=5),
    },
) as dag:
    
    # Task 1: Load and modify suppliers
    load_and_modify_suppliers = DockerOperator(
        task_id="load_and_modify_suppliers",
        image="data-processing:latest",  # Placeholder image
        command=[
            "python", "process_suppliers.py",
            "--input-pattern", "suppliers.csv",
            "--output-pattern", "table_data_2.json",
            "--dataset-id", "2",
            "--table-name", "JOT_"
        ],
        environment={
            "INPUT_PATTERN": "suppliers.csv",
            "OUTPUT_PATTERN": "table_data_2.json",
            "DATASET_ID": "2",
            "TABLE_NAME": "JOT_"
        },
        mounts=[
            {
                "source": "/path/to/data",  # Host path - adjust as needed
                "target": "/data",
                "type": "bind"
            }
        ],
        working_dir="/data",
        do_xcom_push=False,
    )
    
    # Task 2: Reconcile supplier entities
    reconcile_supplier_entities = DockerOperator(
        task_id="reconcile_supplier_entities",
        image="reconciliation-service:latest",  # Placeholder image
        command=[
            "python", "reconcile_entities.py",
            "--column-name", "supplier_name",
            "--reconciliator-id", "wikidataEntity",
            "--dataset-id", "2"
        ],
        environment={
            "COLUMN_NAME": "supplier_name",
            "RECONCILIATOR_ID": "wikidataEntity",
            "DATASET_ID": "2",
            "WIKIDATA_ENDPOINT": "https://www.wikidata.org/w/api.php"  # Assuming Wikidata API endpoint
        },
        mounts=[
            {
                "source": "/path/to/data",  # Host path - adjust as needed
                "target": "/data",
                "type": "bind"
            }
        ],
        working_dir="/data",
        do_xcom_push=False,
    )
    
    # Task 3: Save validated suppliers
    save_validated_suppliers = DockerOperator(
        task_id="save_validated_suppliers",
        image="data-export:latest",  # Placeholder image
        command=[
            "python", "export_validated.py",
            "--output-filename", "enriched_data_2.csv",
            "--dataset-id", "2"
        ],
        environment={
            "OUTPUT_FILENAME": "enriched_data_2.csv",
            "DATASET_ID": "2"
        },
        mounts=[
            {
                "source": "/path/to/data",  # Host path - adjust as needed
                "target": "/data",
                "type": "bind"
            }
        ],
        working_dir="/data",
        do_xcom_push=False,
    )
    
    # Define the linear dependency chain
    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers