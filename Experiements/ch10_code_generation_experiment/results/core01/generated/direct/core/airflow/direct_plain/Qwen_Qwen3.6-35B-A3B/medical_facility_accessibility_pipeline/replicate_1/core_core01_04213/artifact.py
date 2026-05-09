from airflow import DAG
from datetime import datetime, timedelta
from airflow.providers.docker.operators.docker import DockerOperator
import os

default_args = {
    "owner": "airflow",
    "start_date": datetime(2023, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "medical_facility_accessibility_pipeline",
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=["urban_planning", "geospatial"],
) as dag:

    load_task = DockerOperator(
        task_id="load_and_modify_facilities",
        image="medical-pipeline:latest",
        command=[
            "python", "load_facilities.py",
            "--input", "/data/facilities.csv",
            "--output", "/data/table_data_2.json",
            "--dataset_id", "2",
            "--table_name", "JOT_"
        ],
        environment={"DATASET_ID": "2", "TABLE_NAME": "JOT_"},
        volumes={"/tmp/medical/data": {"bind": "/data", "mode": "rw"}},
        auto_remove=True,
    )

    geocode_task = DockerOperator(
        task_id="geocode_facilities",
        image="medical-pipeline:latest",
        command=[
            "python", "geocode.py",
            "--input", "/data/table_data_2.json",
            "--output", "/data/reconciled_table_2.json",
            "--column_name", "address",
            "--reconciliator_id", "geocodingHere"
        ],
        environment={
            "DATASET_ID": "2",
            "COLUMN_NAME": "address",
            "RECONCILIATOR_ID": "geocodingHere",
            "HERE_API_KEY": os.environ.get("HERE_API_KEY", "YOUR_HERE_API_KEY")
        },
        volumes={"/tmp/medical/data": {"bind": "/data", "mode": "rw"}},
        auto_remove=True,
    )

    dist_pt_task = DockerOperator(
        task_id="calc_distance_public_transport",
        image="medical-pipeline:latest",
        command=[
            "python", "calc_dist_pt.py",
            "--input", "/data/reconciled_table_2.json",
            "--geojson", "/data/transport_stops.geojson",
            "--output", "/data/distance_pt_2.json",
            "--extender_id", "spatialDistanceCalculator",
            "--target_layer", "public_transport",
            "--output_column", "distance_to_pt"
        ],
        environment={
            "EXTENDER_ID": "spatialDistanceCalculator",
            "TARGET_LAYER": "public_transport",
            "OUTPUT_COLUMN": "distance_to_pt"
        },
        volumes={"/tmp/medical/data": {"bind": "/data", "mode": "rw"}},
        auto_remove=True,
    )

    dist_res_task = DockerOperator(
        task_id="calc_distance_residential",
        image="medical-pipeline:latest",
        command=[
            "python", "calc_dist_res.py",
            "--input", "/data/distance_pt_2.json",
            "--geojson", "/data/residential_areas.geojson",
            "--output", "/data/column_extended_2.json"
        ],
        environment={},
        volumes={"/tmp/medical/data": {"bind": "/data", "mode": "rw"}},
        auto_remove=True,
    )

    save_task = DockerOperator(
        task_id="save_accessibility_data",
        image="medical-pipeline:latest",
        command=[
            "python", "save_data.py",
            "--input", "/data/column_extended_2.json",
            "--output", "/data/enriched_data_2.csv"
        ],
        environment={},
        volumes={"/tmp/medical/data": {"bind": "/data", "mode": "rw"}},
        auto_remove=True,
    )

    load_task >> geocode_task >> dist_pt_task >> dist_res_task >> save_task