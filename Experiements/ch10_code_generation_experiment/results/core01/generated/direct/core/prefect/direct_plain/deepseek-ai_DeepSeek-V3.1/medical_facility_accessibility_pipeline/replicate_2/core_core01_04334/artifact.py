from prefect import flow, task
from prefect_docker import DockerContainer
from prefect_docker.credentials import DockerRegistryCredentials
from typing import Any, Dict
import asyncio
from prefect import get_run_logger

@task(retries=1)
def load_and_modify_facilities():
    logger = get_run_logger()
    container = DockerContainer(
        image="your-image:tag",  # Replace with appropriate container image
        command=[
            "python", "process_facilities.py",
            "--input", "/tmp/medical/data/facilities.csv",
            "--output", "/tmp/medical/data/table_data_2.json",
            "--dataset_id", "2",
            "--table_name", "JOT_"
        ],
        volumes={"/tmp/medical/data": {"bind": "/tmp/medical/data", "mode": "rw"}}
    )
    result = container.run()
    logger.info(f"Load and modify facilities completed: {result}")
    return result

@task(retries=1)
def geocode_facilities():
    logger = get_run_logger()
    container = DockerContainer(
        image="your-geocoding-image:tag",  # Replace with appropriate container image
        command=[
            "python", "geocode.py",
            "--input", "/tmp/medical/data/table_data_2.json",
            "--output", "/tmp/medical/data/reconciled_table_2.json",
            "--dataset_id", "2",
            "--column_name", "address",
            "--reconciliator_id", "geocodingHere"
        ],
        volumes={"/tmp/medical/data": {"bind": "/tmp/medical/data", "mode": "rw"}},
        environment={"HERE_API_KEY": "your-api-key"}  # Set appropriate environment variable
    )
    result = container.run()
    logger.info(f"Geocode facilities completed: {result}")
    return result

@task(retries=1)
def calc_distance_public_transport():
    logger = get_run_logger()
    container = DockerContainer(
        image="your-spatial-image:tag",  # Replace with appropriate container image
        command=[
            "python", "calculate_distance.py",
            "--input", "/tmp/medical/data/reconciled_table_2.json",
            "--geojson", "/tmp/medical/data/transport_stops.geojson",
            "--output", "/tmp/medical/data/distance_pt_2.json",
            "--extender_id", "spatialDistanceCalculator",
            "--target_layer", "public_transport",
            "--output_column", "distance_to_pt"
        ],
        volumes={"/tmp/medical/data": {"bind": "/tmp/medical/data", "mode": "rw"}}
    )
    result = container.run()
    logger.info(f"Calculate distance to public transport completed: {result}")
    return result

@task(retries=1)
def calc_distance_residential():
    logger = get_run_logger()
    container = DockerContainer(
        image="your-spatial-image:tag",  # Replace with appropriate container image
        command=[
            "python", "calculate_residential_distance.py",
            "--input", "/tmp/medical/data/distance_pt_2.json",
            "--geojson", "/tmp/medical/data/residential_areas.geojson",
            "--output", "/tmp/medical/data/column_extended_2.json"
        ],
        volumes={"/tmp/medical/data": {"bind": "/tmp/medical/data", "mode": "rw"}}
    )
    result = container.run()
    logger.info(f"Calculate distance to residential areas completed: {result}")
    return result

@task(retries=1)
def save_accessibility_data():
    logger = get_run_logger()
    container = DockerContainer(
        image="your-conversion-image:tag",  # Replace with appropriate container image
        command=[
            "python", "save_to_csv.py",
            "--input", "/tmp/medical/data/column_extended_2.json",
            "--output", "/tmp/medical/data/enriched_data_2.csv"
        ],
        volumes={"/tmp/medical/data": {"bind": "/tmp/medical/data", "mode": "rw"}}
    )
    result = container.run()
    logger.info(f"Save accessibility data completed: {result}")
    return result

@flow
def medical_facility_accessibility_pipeline():
    logger = get_run_logger()
    logger.info("Starting Medical Facility Accessibility Pipeline")
    
    # Execute tasks in sequence
    load_result = load_and_modify_facilities()
    geocode_result = geocode_facilities.wait_for(load_result)
    transport_result = calc_distance_public_transport.wait_for(geocode_result)
    residential_result = calc_distance_residential.wait_for(transport_result)
    save_result = save_accessibility_data.wait_for(residential_result)
    
    logger.info("Pipeline completed successfully")

if __name__ == "__main__":
    medical_facility_accessibility_pipeline()