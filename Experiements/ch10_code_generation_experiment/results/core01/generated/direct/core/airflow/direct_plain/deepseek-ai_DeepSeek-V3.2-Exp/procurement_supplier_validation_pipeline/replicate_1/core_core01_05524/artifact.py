from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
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
    default_args=default_args,
    description='Standardize supplier CSV data, reconcile against Wikidata, export enriched dataset',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['procurement', 'supplier', 'validation'],
) as dag:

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
            'INPUT_PATTERN': 'suppliers.csv',
            'OUTPUT_PATTERN': 'table_data_2.json',
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        retries=1,
    )

    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='<appropriate_container_image>',  # Replace with actual image
        command=[
            'reconcile',
            '--column_name', 'supplier_name',
            '--reconciliator_id', 'wikidataEntity',
            '--dataset_id', '2'
        ],
        environment={
            'COLUMN_NAME': 'supplier_name',
            'RECONCILIATOR_ID': 'wikidataEntity',
            'DATASET_ID': '2'
        },
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        retries=1,
    )

    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='<appropriate_container_image>',  # Replace with actual image
        command=[
            'export',
            '--output_filename', 'enriched_data_2.csv',
            '--dataset_id', '2'
        ],
        environment={
            'OUTPUT_FILENAME': 'enriched_data_2.csv',
            'DATASET_ID': '2'
        },
        auto_remove=True,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        retries=1,
    )

    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers