from prefect import flow, task
from prefect_docker import DockerContainer
from typing import List
import subprocess
import requests
import json
import os
import time
from pathlib import Path

@task(retries=1)
def load_and_modify_facilities(dataset_id: int = 2, table_name: str = "JOT_") -> str:
    """Run container to format medical facility data from CSV to JSON."""
    input_path = "/tmp/medical/data/facilities.csv"
    output_path = f"/tmp/medical/data/table_data_{dataset_id}.json"
    
    # Assuming a container image exists for this transformation
    cmd = [
        "docker", "run", "--rm",
        "-v", "/tmp/medical/data:/data",
        "medical-data-formatter:latest",
        "--input", "/data/facilities.csv",
        "--output", f"/data/table_data_{dataset_id}.json",
        "--dataset-id", str(dataset_id),
        "--table-name", table_name
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Container run failed: {result.stderr}")
    
    return output_path

@task(retries=1)
def geocode_facilities(input_file: str, dataset_id: int = 2, column_name: str = "address", reconciliator_id: str = "geocodingHere") -> str:
    """Run container to geocode addresses using HERE Maps API."""
    output_path = f"/tmp/medical/data/reconciled_table_{dataset_id}.json"
    
    # HERE API key should be set as environment variable or retrieved from Prefect secrets
    here_api_key = os.getenv("HERE_API_KEY")
    if not here_api_key:
        raise ValueError("HERE_API_KEY environment variable not set")
    
    cmd = [
        "docker", "run", "--rm",
        "-v", "/tmp/medical/data:/data",
        "-e", f"HERE_API_KEY={here_api_key}",
        "geocoding-container:latest",
        "--input", f"/data/{os.path.basename(input_file)}",
        "--output", f"/data/reconciled_table_{dataset_id}.json",
        "--column", column_name,
        "--reconciliator", reconciliator_id
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Geocoding container failed: {result.stderr}")
    
    return output_path

@task(retries=1)
def calc_distance_public_transport(input_file: str, extender_id: str = "spatialDistanceCalculator", target_layer: str = "public_transport", output_column: str = "distance_to_pt") -> str:
    """Run container to compute distance to public transport stops."""
    dataset_id = 2  # From parameters
    output_path = f"/tmp/medical/data/distance_pt_{dataset_id}.json"
    transport_geojson = "/tmp/medical/data/transport_stops.geojson"
    
    cmd = [
        "docker", "run", "--rm",
        "-v", "/tmp/medical/data:/data",
        "spatial-calculator:latest",
        "--input", f"/data/{os.path.basename(input_file)}",
        "--target", f"/data/{os.path.basename(transport_geojson)}",
        "--output", f"/data/distance_pt_{dataset_id}.json",
        "--extender", extender_id,
        "--target-layer", target_layer,
        "--output-column", output_column
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Distance calculation container failed: {result.stderr}")
    
    return output_path

@task(retries=1)
def calc_distance_residential(input_file: str) -> str:
    """Run container to compute distance to residential zones."""
    dataset_id = 2  # From parameters
    output_path = f"/tmp/medical/data/column_extended_{dataset_id}.json"
    residential_geojson = "/tmp/medical/data/residential_areas.geojson"
    
    cmd = [
        "docker", "run", "--rm",
        "-v", "/tmp/medical/data:/data",
        "spatial-calculator:latest",
        "--input", f"/data/{os.path.basename(input_file)}",
        "--target", f"/data/{os.path.basename(residential_geojson)}",
        "--output", f"/data/column_extended_{dataset_id}.json",
        "--extender", "spatialDistanceCalculator",
        "--target-layer", "residential_areas",
        "--output-column", "distance_to_residential"
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Residential distance calculation container failed: {result.stderr}")
    
    return output_path

@task(retries=1)
def save_accessibility_data(input_file: str) -> str:
    """Run container to save final enriched dataset as CSV."""
    output_path = "/tmp/medical/data/enriched_data_2.csv"
    
    cmd = [
        "docker", "run", "--rm",
        "-v", "/tmp/medical/data:/data",
        "data-exporter:latest",
        "--input", f"/data/{os.path.basename(input_file)}",
        "--output", "/data/enriched_data_2.csv",
        "--format", "csv"
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Data export container failed: {result.stderr}")
    
    return output_path

@flow
def medical_facility_accessibility_pipeline():
    """Main flow for medical facility accessibility pipeline."""
    # Ensure data directory exists
    Path("/tmp/medical/data").mkdir(parents=True, exist_ok=True)
    
    # Execute pipeline steps in sequence
    table_data = load_and_modify_facilities()
    reconciled_data = geocode_facilities(table_data)
    distance_pt = calc_distance_public_transport(reconciled_data)
    column_extended = calc_distance_residential(distance_pt)
    final_output = save_accessibility_data(column_extended)
    
    return final_output

if __name__ == "__main__":
    # Schedule configuration would be added here for deployment
    medical_facility_accessibility_pipeline()