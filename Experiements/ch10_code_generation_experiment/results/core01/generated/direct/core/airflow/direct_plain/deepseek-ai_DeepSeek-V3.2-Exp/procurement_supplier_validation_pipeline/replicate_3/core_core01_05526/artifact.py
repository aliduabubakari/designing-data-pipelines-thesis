from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor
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
    dag_id='procurement_supplier_validation_pipeline',
    description='Standardize supplier CSV data, reconcile against Wikidata, export enriched dataset',
    default_args=default_args,
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['procurement', 'supplier', 'validation'],
) as dag:

    # File sensor to ensure input file exists
    check_suppliers_file = FileSensor(
        task_id='check_suppliers_file',
        filepath='suppliers.csv',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

    # Step 1: Load and modify suppliers
    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='<appropriate_container_image>',  # Replace with actual image
        command=[
            'run_script',
            '--input_pattern', 'suppliers.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_'
        ],
        environment={
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        volumes=['/path/to/data:/data'],  # Adjust mount path as needed
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 2: Reconcile supplier entities
    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='<appropriate_container_image>',  # Replace with actual image
        command=[
            'reconcile',
            '--input_file', 'table_data_2.json',
            '--column_name', 'supplier_name',
            '--reconciliator_id', 'wikidataEntity',
            '--dataset_id', '2'
        ],
        environment={
            'COLUMN_NAME': 'supplier_name',
            'RECONCILIATOR_ID': 'wikidataEntity',
            'DATASET_ID': '2'
        },
        volumes=['/path/to/data:/data'],  # Adjust mount path as needed
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Step 3: Save validated suppliers
    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='<appropriate_container_image>',  # Replace with actual image
        command=[
            'export',
            '--input_file', 'reconciled_table_2.json',
            '--output_filename', 'enriched_data_2.csv',
            '--dataset_id', '2'
        ],
        environment={
            'OUTPUT_FILENAME': 'enriched_data_2.csv',
            'DATASET_ID': '2'
        },
        volumes=['/path/to/data:/data'],  # Adjust mount path as needed
        network_mode='bridge',
        auto_remove=True,
        retries=1,
    )

    # Set up dependencies
    check_suppliers_file >> load_and_modify_suppliers
    load_and_modify_suppliers >> reconcile_supplier_entities
    reconcile_supplier_entities >> save_validated_suppliers