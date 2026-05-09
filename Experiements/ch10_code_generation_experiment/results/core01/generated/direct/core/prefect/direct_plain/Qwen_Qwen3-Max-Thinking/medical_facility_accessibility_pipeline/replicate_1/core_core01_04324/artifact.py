from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect_docker import DockerContainer
import os

DATA_DIR = "/tmp/medical/data"

@task(retries=1)
def load_and_modify_facilities():
    container = DockerContainer(
        image="medical-etl:latest",
        command=[
            "python", "load_and_modify.py",
            "--input", os.path.join(DATA_DIR, "facilities.csv"),
            "--output", os.path.join(DATA_DIR, "table_data_2.json"),
            "--dataset_id", "2",
            "--table_name", "JOT_"
        ],
        volumes=[f"{DATA_DIR}:{DATA_DIR}"]
    )
    container.run()

@task(retries=1)
def geocode_facilities():
    container = DockerContainer(
        image="medical-etl:latest",
        command=[
            "python", "geocode.py",
            "--input", os.path.join(DATA_DIR, "table_data_2.json"),
            "--output", os.path.join(DATA_DIR, "reconciled_table_2.json"),
            "--dataset_id", "2",
            "--column_name", "address",
            "--reconciliator_id", "geocodingHere"
        ],
        volumes=[f"{DATA_DIR}:{DATA_DIR}"]
    )
    container.run()

@task(retries=1)
def calc_distance_public_transport():
    container = DockerContainer(
        image="medical-etl:latest",
        command=[
            "python", "calc_distance.py",
            "--input", os.path.join(DATA_DIR, "reconciled_table_2.json"),
            "--geojson", os.path.join(DATA_DIR, "transport_stops.geojson"),
            "--output", os.path.join(DATA_DIR, "distance_pt_2.json"),
            "--extender_id", "spatialDistanceCalculator",
            "--target_layer", "public_transport",
            "--output_column", "distance_to_pt"
        ],
        volumes=[f"{DATA_DIR}:{DATA_DIR}"]
    )
    container.run()

@task(retries=1)
def calc_distance_residential():
    container = DockerContainer(
        image="medical-etl:latest",
        command=[
            "python", "calc_distance.py",
            "--input", os.path.join(DATA_DIR, "distance_pt_2.json"),
            "--geojson", os.path.join(DATA_DIR, "residential_areas.geojson"),
            "--output", os.path.join(DATA_DIR, "column_extended_2.json"),
            "--extender_id", "spatialDistanceCalculator",
            "--target_layer", "residential",
            "--output_column", "distance_to_residential"
        ],
        volumes=[f"{DATA_DIR}:{DATA_DIR}"]
    )
    container.run()

@task(retries=1)
def save_accessibility_data():
    container = DockerContainer(
        image="medical-etl:latest",
        command=[
            "python", "save.py",
            "--input", os.path.join(DATA_DIR, "column_extended_2.json"),
            "--output", os.path.join(DATA_DIR, "enriched_data_2.csv")
        ],
        volumes=[f"{DATA_DIR}:{DATA_DIR}"]
    )
    container.run()

@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline():
    # Step 1
    step1 = load_and_modify_facilities.submit()
    
    # Step 2
    step2 = geocode_facilities.submit(wait_for=[step1])
    
    # Step 3
    step3 = calc_distance_public_transport.submit(wait_for=[step2])
    
    # Step 4
    step4 = calc_distance_residential.submit(wait_for=[step3])
    
    # Step 5
    save_accessibility_data.submit(wait_for=[step4])

# Note: To schedule this flow, deploy it with a schedule via `prefect deployment build ...`
if __name__ == "__main__":
    medical_facility_accessibility_pipeline()