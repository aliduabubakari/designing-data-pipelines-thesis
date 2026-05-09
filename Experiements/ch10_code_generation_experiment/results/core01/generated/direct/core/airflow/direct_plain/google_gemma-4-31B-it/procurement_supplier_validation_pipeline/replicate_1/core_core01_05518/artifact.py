from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for the DAG
default_args = {
    'owner': 'procurement',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    model_version='procurement_supplier_validation_v1',
    default_args=default_args,
    description='Standardize supplier CSV data, reconcile against Wikidata, and export enriched dataset',
    schedule_interval=None,
    catchup=False,
    tags=['procurement', 'supplier_validation'],
) as dag:

    # Step 1: Ingest and standardize supplier CSV data into structured JSON
    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='procurement-data-tool:latest',  # Assumed image name
        command='python process_suppliers.py',
        environment={
            'input_pattern': 'suppliers.csv',
            'output_pattern': 'table_data_2.json',
            'dataset_id': '2',
            'table_name': 'JOT_',
        },
        mounts=[
            # Assuming host filesystem mapping for data artifacts
            {'source': '/data/procurement', 'target': '/data', 'type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True,
    )

    # Step 2: Reconcile supplier names against Wikidata entities
    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='wikidata-reconciler:latest',  # Assumed image name
        command='python reconcile.py',
        environment={
            'column_name': 'supplier_name',
            'reconciliator_id': 'wikidataEntity',
            'dataset_id': '2',
            'input_file': 'table_data_2.json',
            'output_file': 'reconciled_table_2.json',
        },
        mounts=[
            {'source': '/data/procurement', 'target': '/data', 'type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True,
    )

    # Step 3: Export the enriched supplier data as CSV
    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='procurement-data-tool:latest',  # Assumed image name
        command='python export_suppliers.py',
        environment={
            'output_filename': 'enriched_data_2.csv',
            'dataset_id': '2',
            'input_file': 'reconciled_table_2.json',
        },
        mounts=[
            {'source': '/data/procurement', 'target': '/data', 'type': 'bind'}
        ],
        network_mode='bridge',
        auto_remove=True,
    )

    # Define the linear topology
    load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers