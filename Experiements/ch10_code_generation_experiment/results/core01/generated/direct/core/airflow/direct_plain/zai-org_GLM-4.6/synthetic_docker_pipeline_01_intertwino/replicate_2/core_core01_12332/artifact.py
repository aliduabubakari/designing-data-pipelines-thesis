from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator

with DAG(
    dag_id="synthetic_docker_pipeline_01_intertwino",
    dag_display_name="pipeline_execution_dag",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    default_args={
        "retries": 1,
    },
    tags=["semantic_enrichment", "containerized"],
) as dag:
    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="load-and-modify:latest",
        api_version="auto",
        auto_remove=True,
        command="python -c 'import requests; import os; import glob; import json; "
                "api_url = os.getenv(\"API_URL\"); "
                "input_pattern = os.getenv(\"INPUT_PATTERN\"); "
                "output_pattern = os.getenv(\"OUTPUT_PATTERN\"); "
                "dataset_id = os.getenv(\"DATASET_ID\"); "
                "date_column = os.getenv(\"DATE_COLUMN\"); "
                "table_name = os.getenv(\"TABLE_NAME\"); "
                "for i, file in enumerate(glob.glob(input_pattern)): "
                "  with open(file, \"r\") as f: data = f.read(); "
                "  response = requests.post(f\"{api_url}/process\", "
                "    json={\"data\": data, \"dataset_id\": dataset_id, \"date_column\": date_column, \"table_name\": table_name.format(i)}); "
                "  output_file = output_pattern.format(i); "
                "  with open(output_file, \"w\") as f: json.dump(response.json(), f)'",
        environment={
            "API_URL": "http://load-and-modify:3003/api/",
            "INPUT_PATTERN": "*.csv",
            "OUTPUT_PATTERN": "table_data_{}.json",
            "DATASET_ID": "2",
            "DATE_COLUMN": "Fecha_id",
            "TABLE_NAME": "JOT_{}",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        working_dir="/app/data",
    )

    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="reconciliation:latest",
        api_version="auto",
        auto_remove=True,
        command="python -c 'import requests; import os; import glob; import json; "
                "api_url = os.getenv(\"API_URL\"); "
                "reconciliator_id = os.getenv(\"RECONCILIATOR_ID\"); "
                "column_name = os.getenv(\"COLUMN_NAME\"); "
                "input_pattern = os.getenv(\"INPUT_PATTERN\"); "
                "output_pattern = os.getenv(\"OUTPUT_PATTERN\"); "
                "for i, file in enumerate(glob.glob(input_pattern)): "
                "  with open(file, \"r\") as f: data = json.load(f); "
                "  response = requests.post(f\"{api_url}/reconcile\", "
                "    json={\"data\": data, \"reconciliator_id\": reconciliator_id, \"column_name\": column_name}); "
                "  output_file = output_pattern.format(i); "
                "  with open(output_file, \"w\") as f: json.dump(response.json(), f)'",
        environment={
            "API_URL": "http://reconciliation:3000/api/reconciliation",
            "RECONCILIATOR_ID": "1",
            "COLUMN_NAME": "column_to_reconcile",
            "INPUT_PATTERN": "table_data_*.json",
            "OUTPUT_PATTERN": "reconciliated_data_{}.json",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        working_dir="/app/data",
    )

    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="openmeteo-extension:latest",
        api_version="auto",
        auto_remove=True,
        command="python -c 'import requests; import os; import glob; import json; "
                "api_url = os.getenv(\"API_URL\"); "
                "extender_id = os.getenv(\"EXTENDER_ID\"); "
                "properties = os.getenv(\"PROPERTIES\"); "
                "input_pattern = os.getenv(\"INPUT_PATTERN\"); "
                "output_pattern = os.getenv(\"OUTPUT_PATTERN\"); "
                "for i, file in enumerate(glob.glob(input_pattern)): "
                "  with open(file, \"r\") as f: data = json.load(f); "
                "  response = requests.post(f\"{api_url}/extend\", "
                "    json={\"data\": data, \"extender_id\": extender_id, \"properties\": properties.split(\",\")}); "
                "  output_file = output_pattern.format(i); "
                "  with open(output_file, \"w\") as f: json.dump(response.json(), f)'",
        environment={
            "API_URL": "http://openmeteo:3000/api/extension",
            "EXTENDER_ID": "1",
            "PROPERTIES": "temperature,humidity",
            "INPUT_PATTERN": "reconciliated_data_*.json",
            "OUTPUT_PATTERN": "openmeteo_extended_data_{}.json",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        working_dir="/app/data",
    )

    column_extension = DockerOperator(
        task_id="column_extension",
        image="column-extension:latest",
        api_version="auto",
        auto_remove=True,
        command="python -c 'import requests; import os; import glob; import json; "
                "api_url = os.getenv(\"API_URL\"); "
                "id_extender = os.getenv(\"ID_EXTENDER\"); "
                "properties = os.getenv(\"PROPERTIES\"); "
                "input_pattern = os.getenv(\"INPUT_PATTERN\"); "
                "output_pattern = os.getenv(\"OUTPUT_PATTERN\"); "
                "for i, file in enumerate(glob.glob(input_pattern)): "
                "  with open(file, \"r\") as f: data = json.load(f); "
                "  response = requests.post(f\"{api_url}/extend\", "
                "    json={\"data\": data, \"id_extender\": id_extender, \"properties\": properties.split(\",\")}); "
                "  output_file = output_pattern.format(i); "
                "  with open(output_file, \"w\") as f: json.dump(response.json(), f)'",
        environment={
            "API_URL": "http://column-extension:3000/api/extension",
            "ID_EXTENDER": "1",
            "PROPERTIES": "property1,property2",
            "INPUT_PATTERN": "openmeteo_extended_data_*.json",
            "OUTPUT_PATTERN": "column_extended_data_{}.json",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        working_dir="/app/data",
    )

    save = DockerOperator(
        task_id="save",
        image="data-exporter:latest",
        api_version="auto",
        auto_remove=True,
        command="python -c 'import json; import os; import glob; import pandas as pd; "
                "input_pattern = os.getenv(\"INPUT_PATTERN\"); "
                "output_filename = os.getenv(\"OUTPUT_FILENAME\"); "
                "data_directory = os.getenv(\"DATA_DIRECTORY\"); "
                "all_data = []; "
                "for file in glob.glob(input_pattern): "
                "  with open(file, \"r\") as f: data = json.load(f); "
                "  all_data.extend(data if isinstance(data, list) else [data]); "
                "df = pd.DataFrame(all_data); "
                "df.to_csv(output_filename, index=False)'",
        environment={
            "INPUT_PATTERN": "column_extended_data_*.json",
            "OUTPUT_FILENAME": "final_output.csv",
            "DATA_DIRECTORY": "/app/data",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        working_dir="/app/data",
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save