from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator

with DAG(
    dag_id="synthetic_docker_pipeline_01_intertwino",
    dag_display_name="pipeline_execution_dag",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    default_args={
        "retries": 1,
    },
    tags=["semantic_enrichment", "batch"],
    description="Execute a linear containerized enrichment workflow that loads CSV files, reconciles values, enriches with OpenMeteo weather properties, extends columns, and saves a final CSV output.",
) as dag:
    
    load_and_modify = DockerOperator(
        task_id="load_and_modify",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command=[
            "python",
            "-c",
            """
import requests
import glob
import json
import os

api_url = "http://load-and-modify:3003/api/"
input_pattern = "*.csv"
output_pattern = "table_data_{}.json"
dataset_id = "2"
date_column = "Fecha_id"
table_name_template = "JOT_{}"

data_dir = "/app/data"
os.chdir(data_dir)

csv_files = glob.glob(input_pattern)
for i, csv_file in enumerate(csv_files):
    with open(csv_file, 'r') as f:
        data = f.read()
    
    payload = {
        "data": data,
        "dataset_id": dataset_id,
        "date_column": date_column,
        "table_name": table_name_template.format(i)
    }
    
    response = requests.post(f"{api_url}process", json=payload)
    response.raise_for_status()
    
    output_file = output_pattern.format(i)
    with open(output_file, 'w') as f:
        json.dump(response.json(), f)
            """
        ],
        environment={
            "PYTHONUNBUFFERED": "1",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    reconciliation = DockerOperator(
        task_id="reconciliation",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command=[
            "python",
            "-c",
            """
import requests
import glob
import json
import os

api_url = "http://reconciliation:3000/api/reconciliation"
reconciliator_id = "1"
column_name = "column_to_reconcile"
input_pattern = "table_data_*.json"
output_pattern = "reconciliated_data_{}.json"

data_dir = "/app/data"
os.chdir(data_dir)

json_files = glob.glob(input_pattern)
for i, json_file in enumerate(json_files):
    with open(json_file, 'r') as f:
        data = json.load(f)
    
    payload = {
        "data": data,
        "reconciliator_id": reconciliator_id,
        "column_name": column_name
    }
    
    response = requests.post(api_url, json=payload)
    response.raise_for_status()
    
    output_file = output_pattern.format(i)
    with open(output_file, 'w') as f:
        json.dump(response.json(), f)
            """
        ],
        environment={
            "PYTHONUNBUFFERED": "1",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    openmeteo_extension = DockerOperator(
        task_id="openmeteo_extension",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command=[
            "python",
            "-c",
            """
import requests
import glob
import json
import os

api_url = "http://openmeteo:3000/api/extension"
extender_id = "1"
properties = "temperature,humidity"
input_pattern = "reconciliated_data_*.json"
output_pattern = "openmeteo_extended_data_{}.json"

data_dir = "/app/data"
os.chdir(data_dir)

json_files = glob.glob(input_pattern)
for i, json_file in enumerate(json_files):
    with open(json_file, 'r') as f:
        data = json.load(f)
    
    payload = {
        "data": data,
        "extender_id": extender_id,
        "properties": properties.split(',')
    }
    
    response = requests.post(api_url, json=payload)
    response.raise_for_status()
    
    output_file = output_pattern.format(i)
    with open(output_file, 'w') as f:
        json.dump(response.json(), f)
            """
        ],
        environment={
            "PYTHONUNBUFFERED": "1",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    column_extension = DockerOperator(
        task_id="column_extension",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command=[
            "python",
            "-c",
            """
import requests
import glob
import json
import os

api_url = "http://column-extension:3000/api/extension"
id_extender = "1"
properties = "property1,property2"
input_pattern = "openmeteo_extended_data_*.json"
output_pattern = "column_extended_data_{}.json"

data_dir = "/app/data"
os.chdir(data_dir)

json_files = glob.glob(input_pattern)
for i, json_file in enumerate(json_files):
    with open(json_file, 'r') as f:
        data = json.load(f)
    
    payload = {
        "data": data,
        "id_extender": id_extender,
        "properties": properties.split(',')
    }
    
    response = requests.post(api_url, json=payload)
    response.raise_for_status()
    
    output_file = output_pattern.format(i)
    with open(output_file, 'w') as f:
        json.dump(response.json(), f)
            """
        ],
        environment={
            "PYTHONUNBUFFERED": "1",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    save = DockerOperator(
        task_id="save",
        image="pipeline-worker:latest",
        api_version="auto",
        auto_remove=True,
        command=[
            "python",
            "-c",
            """
import glob
import json
import csv
import os

input_pattern = "column_extended_data_*.json"
output_filename = "final_output.csv"
data_directory = "/app/data"

os.chdir(data_directory)

json_files = glob.glob(input_pattern)
all_data = []

for json_file in json_files:
    with open(json_file, 'r') as f:
        data = json.load(f)
        if isinstance(data, list):
            all_data.extend(data)
        else:
            all_data.append(data)

if all_data:
    with open(output_filename, 'w', newline='') as csvfile:
        if all_data:
            fieldnames = all_data[0].keys()
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(all_data)
            """
        ],
        environment={
            "PYTHONUNBUFFERED": "1",
        },
        mounts=[
            {
                "source": "/app/data",
                "target": "/app/data",
                "type": "bind",
            }
        ],
        network_mode="bridge",
        docker_url="unix://var/run/docker.sock",
    )

    load_and_modify >> reconciliation >> openmeteo_extension >> column_extension >> save