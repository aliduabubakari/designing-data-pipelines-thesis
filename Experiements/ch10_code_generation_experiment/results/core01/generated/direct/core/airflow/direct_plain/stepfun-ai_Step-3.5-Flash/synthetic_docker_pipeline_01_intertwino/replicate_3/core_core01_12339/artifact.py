from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator, Mount

# Host data directory that is mounted to /app/data in the containers.
# This must be set to the actual host path containing the input CSV files.
HOST_DATA_DIR = "/app/data"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'synthetic_docker_pipeline_01_intertwino',
    default_args=default_args,
    description='pipeline_execution_dag',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=['semantic_enrichment'],
)

load_and_modify = DockerOperator(
    task_id='load_and_modify',
    image='load_and_modify:latest',
    environment={
        "api_url": "http://load-and-modify:3003/api/",
        "input_pattern": "*.csv",
        "output_pattern": "table_data_{}.json",
        "dataset_id": "2",
        "date_column": "Fecha_id",
        "table_name": "JOT_{}",
    },
    mounts=[Mount(source=HOST_DATA_DIR, target="/app/data", type='bind')],
    dag=dag,
)

reconciliation = DockerOperator(
    task_id='reconciliation',
    image='reconciliation:latest',
    environment={
        "api_url": "http://reconciliation:3000/api/reconciliation",
        "reconciliator_id": "1",
        "column_name": "column_to_reconcile",
        "input_pattern": "table_data_*.json",
        "output_pattern": "reconciliated_data_{}.json",
    },
    mounts=[Mount(source=HOST_DATA_DIR, target="/app/data", type='bind')],
    dag=dag,
)

openmeteo_extension = DockerOperator(
    task_id='openmeteo_extension',
    image='openmeteo_extension:latest',
    environment={
        "api_url": "http://openmeteo:3000/api/extension",
        "extender_id": "1",
        "properties": "temperature,humidity",
        "input_pattern": "reconciliated_data_*.json",
        "output_pattern": "openmeteo_extended_data_{}.json",
    },
    mounts=[Mount(source=HOST_DATA_DIR, target="/app/data", type='bind')],
    dag=dag,
)

column_extension = DockerOperator(
    task_id='column_extension',
    image='column_extension:latest',
    environment={
        "api_url": "http://column-extension:3000/api/extension",
        "id_extender": "1",
        "properties": "property1,property2",
        "input_pattern": "openmeteo_extended_data_*.json",
        "output_pattern": "column_extended_data_{}.json",
    },
    mounts=[Mount(source=HOST_DATA_DIR, target="/app/data", type='bind')],
    dag=dag,
)

save = DockerOperator(
    task_id='save',
    image='save:latest',
    environment={
        "input_pattern": "column_extended_data_*.json",
        "output_filename": "final_output.csv",
        "data_directory": "/app/data",
    },
    mounts=[Mount(source=HOST_DATA_DIR, target="/app/data", type='bind')],
    dag=dag,
)

load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save