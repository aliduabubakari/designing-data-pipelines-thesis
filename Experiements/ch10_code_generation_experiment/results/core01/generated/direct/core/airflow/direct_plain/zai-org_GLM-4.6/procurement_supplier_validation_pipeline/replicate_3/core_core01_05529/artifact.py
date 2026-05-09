from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator

with DAG(
    dag_id="procurement_supplier_validation_pipeline",
    dag_display_name="procurement_supplier_validation_v1",
    description="Standardize supplier CSV data, reconcile supplier names against Wikidata entities, and export an enriched validated supplier dataset.",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    tags=["procurement", "supplier", "validation"],
    default_args={
        "retries": 1,
    },
) as dag:
    load_and_modify_suppliers = DockerOperator(
        task_id="load_and_modify_suppliers",
        image="data-processor:latest",
        command=[
            "python",
            "process_suppliers.py",
            "--input_pattern", "suppliers.csv",
            "--output_pattern", "table_data_2.json",
            "--dataset_id", "2",
            "--table_name", "JOT_"
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mounts=[
            {"source": "/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    reconcile_supplier_entities = DockerOperator(
        task_id="reconcile_supplier_entities",
        image="wikidata-reconciliator:latest",
        command=[
            "python",
            "reconcile_entities.py",
            "--input_file", "table_data_2.json",
            "--output_file", "reconciled_table_2.json",
            "--column_name", "supplier_name",
            "--reconciliator_id", "wikidataEntity",
            "--dataset_id", "2"
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mounts=[
            {"source": "/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    save_validated_suppliers = DockerOperator(
        task_id="save_validated_suppliers",
        image="data-exporter:latest",
        command=[
            "python",
            "export_validated.py",
            "--input_file", "reconciled_table_2.json",
            "--output_filename", "enriched_data_2.csv",
            "--dataset_id", "2"
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mounts=[
            {"source": "/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers