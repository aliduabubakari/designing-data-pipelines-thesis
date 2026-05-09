import os
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.exceptions import AirflowSkipException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    default_args=default_args,
    description='Standardize supplier CSV data, reconcile against Wikidata, export enriched dataset',
    schedule_interval=None,
    catchup=False,
    tags=['procurement', 'supplier', 'validation'],
) as dag:

    # Sensor to wait for input file
    wait_for_suppliers_csv = FileSensor(
        task_id='wait_for_suppliers_csv',
        filepath='suppliers.csv',
        fs_conn_id='fs_default',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Step 1: load_and_modify_suppliers
    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='your_container_image_for_standardization',  # Replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', 'standardize_suppliers.py',
            '--input_pattern', 'suppliers.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_'
        ],
        environment={
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        volumes=[
            '/path/to/host/files:/data',  # Replace with actual host path
        ],
        network_mode='bridge',
        retries=1,
    )

    # Step 2: reconcile_supplier_entities
    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='your_container_image_for_reconciliation',  # Replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', 'reconcile_suppliers.py',
            '--input_file', 'table_data_2.json',
            '--output_file', 'reconciled_table_2.json',
            '--column_name', 'supplier_name',
            '--reconciliator_id', 'wikidataEntity',
            '--dataset_id', '2'
        ],
        environment={
            'COLUMN_NAME': 'supplier_name',
            'RECONCILIATOR_ID': 'wikidataEntity',
            'DATASET_ID': '2'
        },
        volumes=[
            '/path/to/host/files:/data',  # Replace with actual host path
        ],
        network_mode='bridge',
        retries=1,
    )

    # Step 3: save_validated_suppliers
    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='your_container_image_for_export',  # Replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', 'export_suppliers.py',
            '--input_file', 'reconciled_table_2.json',
            '--output_filename', 'enriched_data_2.csv',
            '--dataset_id', '2'
        ],
        environment={
            'OUTPUT_FILENAME': 'enriched_data_2.csv',
            'DATASET_ID': '2'
        },
        volumes=[
            '/path/to/host/files:/data',  # Replace with actual host path
        ],
        network_mode='bridge',
        retries=1,
    )

    # Set up dependencies
    wait_for_suppliers_csv >> load_and_modify_suppliers
    load_and_modify_suppliers >> reconcile_supplier_entities
    reconcile_supplier_entities >> save_validated_suppliers