from airflow import DAG
from airflow.operators.docker import DockerOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'retries': 1,
}

with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    default_args=default_args,
    description='Standardize supplier CSV data, reconcile against Wikidata, and export enriched dataset',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['procurement', 'supplier', 'validation'],
) as dag:

    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='your_reconciliation_image:latest',  # Replace with actual image
        command=[
            'load_and_modify',
            '--input_pattern=suppliers.csv',
            '--output_pattern=table_data_2.json',
            '--dataset_id=2',
            '--table_name=JOT_'
        ],
        auto_remove=True,
        retries=1,
        mount_tmp_dir=False
    )

    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='your_reconciliation_image:latest',  # Replace with actual image
        command=[
            'reconcile',
            '--column_name=supplier_name',
            '--reconciliator_id=wikidataEntity',
            '--dataset_id=2'
        ],
        auto_remove=True,
        retries=1,
        mount_tmp_dir=False
    )

    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='your_reconciliation_image:latest',  # Replace with actual image
        command=[
            'export',
            '--output_filename=enriched_data_2.csv',
            '--dataset_id=2'
        ],
        auto_remove=True,
        retries=1,
        mount_tmp_dir=False
    )

    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers