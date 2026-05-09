from prefect import flow, task
from prefect_docker import DockerContainer
from typing import Any
import subprocess
import os

WORKSPACE_DIR = "/tmp/medical/data"

@task(retries=1)
def load_and_modify_facilities() -> str:
    """Load and format medical facility data from CSV to JSON."""
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{WORKSPACE_DIR}:/data",
        "your-container-image:tag",
        "--input", "/data/facilities.csv",
        "--output", "/data/table_data_2.json",
        "--dataset_id", "2",
        "--table_name", "JOT_"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Container run failed: {result.stderr}")
    return os.path.join(WORKSPACE_DIR, "table_data_2.json")

@task(retries=1)
def geocode_facilities(table_data_path: str) -> str:
    """Geocode facility addresses using HERE Maps API."""
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{WORKSPACE_DIR}:/data",
        "-e", "HERE_API_KEY=your_api_key_here",  # Replace with actual API key
        "your-geocoding-container:tag",
        "--input", "/data/table_data_2.json",
        "--output", "/data/reconciled_table_2.json",
        "--dataset_id", "2",
        "--column_name", "address",
        "--reconciliator_id", "geocodingHere"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Container run failed: {result.stderr}")
    return os.path.join(WORKSPACE_DIR, "reconciled_table_2.json")

@task(retries=1)
def calc_distance_public_transport(reconciled_table_path: str) -> str:
    """Compute distance from facilities to public transport stops."""
    transport_stops_path = os.path.join(WORKSPACE_DIR, "transport_stops.geojson")
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{WORKSPACE_DIR}:/data",
        "your-spatial-container:tag",
        "--input", "/data/reconciled_table_2.json",
        "--geojson", "/data/transport_stops.geojson",
        "--output", "/data/distance_pt_2.json",
        "--extender_id", "spatialDistanceCalculator",
        "--target_layer", "public_transport",
        "--output_column", "distance_to_pt"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Container run failed: {result.stderr}")
    return os.path.join(WORKSPACE_DIR, "distance_pt_2.json")

@task(retries=1)
def calc_distance_residential(distance_pt_path: str) -> str:
    """Compute distance from facilities to residential zones."""
    residential_areas_path = os.path.join(WORKSPACE_DIR, "residential_areas.geojson")
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{WORKSPACE_DIR}:/data",
        "your-spatial-container:tag",
        "--input", "/data/distance_pt_2.json",
        "--geojson", "/data/residential_areas.geojson",
        "--output", "/data/column_extended_2.json"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Container run failed: {result.stderr}")
    return os.path.join(WORKSPACE_DIR, "column_extended_2.json")

@task(retries=1)
def save_accessibility_data(column_extended_path: str) -> str:
    """Save the final enriched accessibility dataset."""
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{WORKSPACE_DIR}:/data",
        "your-conversion-container:tag",
        "--input", "/data/column_extended_2.json",
        "--output", "/data/enriched_data_2.csv"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Container run failed: {result.stderr}")
    return os.path.join(WORKSPACE_DIR, "enriched_data_2.csv")

@flow
def medical_facility_accessibility_pipeline():
    """Main flow for medical facility accessibility pipeline."""
    # Ensure workspace directory exists
    os.makedirs(WORKSPACE_DIR, exist_ok=True)
    
    # Execute pipeline steps in sequence
    table_data = load_and_modify_facilities()
    reconciled_table = geocode_facilities(table_data)
    distance_pt = calc_distance_public_transport(reconciled_table)
    column_extended = calc_distance_residential(distance_pt)
    result = save_accessibility_data(column_extended)
    
    return result

if __name__ == "__main__":
    # Schedule deployment can be configured via Prefect CLI or UI
    medical_facility_accessibility_pipeline()