from airflow import DAG
from datetime import datetime
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'start_date': datetime(2023, 1, 1),
}

with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=['procurement', 'validation']
) as dag:

    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='supplier-validation:latest',
        command=['python', 'load_and_modify.py'],
        environment={
            'INPUT_PATTERN': 'suppliers.csv',
            'OUTPUT_PATTERN': 'table_data_2.json',
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        volumes={'/data': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
    )

    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='supplier-validation:latest',
        command=['python', 'reconcile.py'],
        environment={
            'INPUT_FILE': 'table_data_2.json',
            'OUTPUT_FILE': 'reconciled_table_2.json',
            'COLUMN_NAME': 'supplier_name',
            'RECONCILIATOR_ID': 'wikidataEntity',
            'DATASET_ID': '2'
        },
        volumes={'/data': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
    )

    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='supplier-validation:latest',
        command=['python', 'save_validated.py'],
        environment={
            'INPUT_FILE': 'reconciled_table_2.json',
            'OUTPUT_FILENAME': 'enriched_data_2.csv',
            'DATASET_ID': '2'
        },
        volumes={'/data': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
    )

    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers