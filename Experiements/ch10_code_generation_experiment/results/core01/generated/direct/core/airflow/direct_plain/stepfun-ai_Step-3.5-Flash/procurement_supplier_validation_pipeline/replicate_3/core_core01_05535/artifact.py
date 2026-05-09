from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'procurement',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    description='Procurement Supplier Validation Pipeline',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    start_date=days_ago(1),
    tags=['procurement', 'supplier-validation'],
) as dag:

    # Task 1: Load and modify suppliers
    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='procurement-supplier-validation-load-modify:latest',
        api_version='auto',
        auto_remove=True,
        command=None,
        environment={
            'INPUT_PATTERN': 'suppliers.csv',
            'OUTPUT_PATTERN': 'table_data_2.json',
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        volumes=['/opt/airflow/data:/work'],
        working_dir='/work',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        retries=1,
        mount_tmp_dir=False,
    )

    # Task 2: Reconcile supplier entities
    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='procurement-supplier-validation-reconcile:latest',
        api_version='auto',
        auto_remove=True,
        command=None,
        environment={
            'COLUMN_NAME': 'supplier_name',
            'RECONCILIATOR_ID': 'wikidataEntity',
            'DATASET_ID': '2'
        },
        volumes=['/opt/airflow/data:/work'],
        working_dir='/work',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        retries=1,
        mount_tmp_dir=False,
    )

    # Task 3: Save validated suppliers
    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='procurement-supplier-validation-save:latest',
        api_version='auto',
        auto_remove=True,
        command=None,
        environment={
            'DATASET_ID': '2',
            'OUTPUT_FILENAME': 'enriched_data_2.csv'
        },
        volumes=['/opt/airflow/data:/work'],
        working_dir='/work',
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge',
        retries=1,
        mount_tmp_dir=False,
    )

    # Define dependencies
    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers