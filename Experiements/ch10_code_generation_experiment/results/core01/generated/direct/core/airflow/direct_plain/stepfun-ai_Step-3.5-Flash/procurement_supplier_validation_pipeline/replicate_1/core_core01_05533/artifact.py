from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.dates import days_ago

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# Define the DAG
with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    default_args=default_args,
    description='Procurement Supplier Validation Pipeline',
    schedule_interval=None,  # Manual execution
    catchup=False,
    start_date=days_ago(1),
    tags=['procurement', 'supplier', 'validation'],
) as dag:

    # Task 1: load_and_modify_suppliers
    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='supplier-data-processor:latest',  # Replace with actual container image
        api_version='auto',
        auto_remove=True,
        command='python /app/load_and_modify.py',  # Replace with actual command
        environment={
            'INPUT_PATTERN': 'suppliers.csv',
            'OUTPUT_PATTERN': 'table_data_2.json',
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        volumes=[
            '/opt/airflow/data:/data:rw'  # Mount host data directory to container
        ],
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        retries=1,
        # Note: Ensure the container image supplier-data-processor:latest is available
    )

    # Task 2: reconcile_supplier_entities
    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='supplier-reconciler:latest',  # Replace with actual container image
        api_version='auto',
        auto_remove=True,
        command='python /app/reconcile.py',  # Replace with actual command
        environment={
            'COLUMN_NAME': 'supplier_name',
            'RECONCILIATOR_ID': 'wikidataEntity',
            'DATASET_ID': '2'
        },
        volumes=[
            '/opt/airflow/data:/data:rw'
        ],
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        retries=1,
        # Note: Container must have network access to Wikidata reconciliation service
    )

    # Task 3: save_validated_suppliers
    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='supplier-data-exporter:latest',  # Replace with actual container image
        api_version='auto',
        auto_remove=True,
        command='python /app/save.py',  # Replace with actual command
        environment={
            'OUTPUT_FILENAME': 'enriched_data_2.csv',
            'DATASET_ID': '2'
        },
        volumes=[
            '/opt/airflow/data:/data:rw'
        ],
        working_dir='/data',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        retries=1,
    )

    # Define the linear pipeline dependencies
    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers