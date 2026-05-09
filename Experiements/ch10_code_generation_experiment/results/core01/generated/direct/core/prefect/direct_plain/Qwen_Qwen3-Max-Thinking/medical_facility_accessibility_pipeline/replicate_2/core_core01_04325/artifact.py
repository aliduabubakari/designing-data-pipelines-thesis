from prefect import flow, task
from prefect.tasks import task_input_hash
from typing import Any
import subprocess
import os

DATA_DIR = "/tmp/medical/data"

@task(retries=1)
def load_and_modify_facilities():
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{DATA_DIR}:/data",
        "medical-etl:latest",
        "load_and_modify",
        "--input", "/data/facilities.csv",
        "--output", "/data/table_data_2.json",
        "--dataset_id", "2",
        "--table_name", "JOT_"
    ]
    subprocess.run(cmd, check=True)

@task(retries=1)
def geocode_facilities():
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{DATA_DIR}:/data",
        "medical-etl:latest",
        "geocode",
        "--input", "/data/table_data_2.json",
        "--output", "/data/reconciled_table_2.json",
        "--dataset_id", "2",
        "--column_name", "address",
        "--reconciliator_id", "geocodingHere"
    ]
    subprocess.run(cmd, check=True)

@task(retries=1)
def calc_distance_public_transport():
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{DATA_DIR}:/data",
        "medical-etl:latest",
        "calc_distance",
        "--input", "/data/reconciled_table_2.json",
        "--geojson", "/data/transport_stops.geojson",
        "--output", "/data/distance_pt_2.json",
        "--extender_id", "spatialDistanceCalculator",
        "--target_layer", "public_transport",
        "--output_column", "distance_to_pt"
    ]
    subprocess.run(cmd, check=True)

@task(retries=1)
def calc_distance_residential():
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{DATA_DIR}:/data",
        "medical-etl:latest",
        "calc_distance",
        "--input", "/data/distance_pt_2.json",
        "--geojson", "/data/residential_areas.geojson",
        "--output", "/data/column_extended_2.json",
        "--extender_id", "spatialDistanceCalculator",
        "--target_layer", "residential",
        "--output_column", "distance_to_residential"
    ]
    subprocess.run(cmd, check=True)

@task(retries=1)
def save_accessibility_data():
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{DATA_DIR}:/data",
        "medical-etl:latest",
        "save_csv",
        "--input", "/data/column_extended_2.json",
        "--output", "/data/enriched_data_2.csv"
    ]
    subprocess.run(cmd, check=True)

@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline():
    # Ensure data directory exists
    os.makedirs(DATA_DIR, exist_ok=True)

    step1 = load_and_modify_facilities.submit()
    step2 = geocode_facilities.submit(wait_for=[step1])
    step3 = calc_distance_public_transport.submit(wait_for=[step2])
    step4 = calc_distance_residential.submit(wait_for=[step3])
    save_accessibility_data.submit(wait_for=[step4])

# Note: To schedule this flow, deploy it with a CronSchedule or IntervalSchedule
# using `prefect deployment build ...` and specify the desired schedule.

if __name__ == "__main__":
    medical_facility_accessibility_pipeline()