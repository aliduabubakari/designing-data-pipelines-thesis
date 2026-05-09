from datetime import datetime
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'procurement',
    'depends_on_past': False,
    'retries': 1,
}

with DAG(
    dag_id='procurement_supplier_validation_pipeline',
    default_args=default_args,
    description='Standardize supplier CSV data, reconcile supplier names against Wikidata entities, and export an enriched validated supplier dataset.',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['procurement', 'validation'],
) as dag:

    start = EmptyOperator(task_id='start_pipeline')

    # Step 1: load_and_modify_suppliers
    # Mechanism: container_run
    # Objective: Ingest and standardize supplier CSV data into structured JSON.
    load_and_modify_suppliers = DockerOperator(
        task_id='load_and_modify_suppliers',
        image='procurement-processor:latest',
        command='python main.py --input_pattern suppliers.csv --output_pattern table_data_2.json --dataset_id 2 --table_name JOT_',
        environment={
            'INPUT_FILE': 'suppliers.csv',
            'OUTPUT_FILE': 'table_data_2.json',
            'DATASET_ID': '2',
            'TABLE_NAME': 'JOT_'
        },
        # Assuming host filesystem mounts are required for file I/O
        mounts=[
            {
                'source': '/tmp/procurement_data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge'
    )

    # Step 2: reconcile_supplier_entities
    # Mechanism: container_run
    # Objective: Reconcile supplier names against Wikidata entities.
    reconcile_supplier_entities = DockerOperator(
        task_id='reconcile_supplier_entities',
        image='wikidata-reconciler:latest',
        command='python reconcile.py --column_name supplier_name --reconciliator_id wikidataEntity --dataset_id 2',
        environment={
            'INPUT_FILE': 'table_data_2.json',
            'OUTPUT_FILE': 'reconciled_table_2.json',
            'COLUMN_NAME': 'supplier_name',
            'RECONCILIATOR_ID': 'wikidataEntity',
            'DATASET_ID': '2'
        },
        mounts=[
            {
                'source': '/tmp/procurement_data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge'
    )

    # Step 3: save_validated_suppliers
    # Mechanism: container_run
    # Objective: Export the enriched supplier data as CSV.
    save_validated_suppliers = DockerOperator(
        task_id='save_validated_suppliers',
        image='procurement-exporter:latest',
        command='python export.py --output_filename enriched_data_2.csv --dataset_id 2',
        environment={
            'INPUT_FILE': 'reconciled_table_2.json',
            'OUTPUT_FILENAME': 'enriched_data_2.csv',
            'DATASET_ID': '2'
        },
        mounts=[
            {
                'source': '/tmp/procurement_data',
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge'
    )

    end = EmptyOperator(task_id='end_pipeline')

    # Explicit Dependencies
    start >> load_and_modify_suppliers >> reconcile_supplier_entities >> save_validated_suppliers >> end