from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'procurement_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    default_args=default_args,
    description='Standardize supplier CSV data, reconcile supplier names against Wikidata entities, and export an enriched validated supplier dataset.',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['procurement', 'supplier_validation'],
) as dag:

    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='procurement-supplier-processor:latest',
        command=[
            '--input_pattern', 'suppliers.csv',
            '--output_pattern', 'table_data_2.json',
            '--dataset_id', '2',
            '--table_name', 'JOT_'
        ],
        auto_remove=True,
        mount_tmp_dir=False,
        network_mode='bridge',
        environment={},
    )

    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='wikidata-reconciliator:latest',
        command=[
            '--input_file', 'table_data_2.json',
            '--output_file', 'reconciled_table_2.json',
            '--column_name', 'supplier_name',
            '--reconciliator_id', 'wikidataEntity',
            '--dataset_id', '2'
        ],
        auto_remove=True,
        mount_tmp_dir=False,
        network_mode='bridge',
        environment={},
    )

    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='procurement-supplier-exporter:latest',
        command=[
            '--input_file', 'reconciled_table_2.json',
            '--output_filename', 'enriched_data_2.csv',
            '--dataset_id', '2'
        ],
        auto_remove=True,
        mount_tmp_dir=False,
        network_mode='bridge',
        environment={},
    )

    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers