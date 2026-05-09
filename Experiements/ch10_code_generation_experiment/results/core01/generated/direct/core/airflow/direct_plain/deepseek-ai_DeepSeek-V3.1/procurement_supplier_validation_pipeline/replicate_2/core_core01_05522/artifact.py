from airflow import DAG
from airflow.operators.docker_operator import DockerOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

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
    description='Standardize supplier CSV data, reconcile against Wikidata, and export enriched dataset.',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['procurement', 'supplier', 'validation'],
) as dag:

    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='<image_placeholder>',  # Replace with actual container image
        command=[
            '--input_pattern', 'suppliers.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_'
        ],
        auto_remove=True,
        retries=1,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge'
    )

    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='<image_placeholder>',  # Replace with actual container image
        command=[
            '--column_name', 'supplier_name',
            '--reconciliator_id', 'wikidataEntity',
            '--dataset_id', '2'
        ],
        auto_remove=True,
        retries=1,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge'
    )

    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='<image_placeholder>',  # Replace with actual container image
        command=[
            '--output_filename', 'enriched_data_2.csv',
            '--dataset_id', '2'
        ],
        auto_remove=True,
        retries=1,
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge'
    )

    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers