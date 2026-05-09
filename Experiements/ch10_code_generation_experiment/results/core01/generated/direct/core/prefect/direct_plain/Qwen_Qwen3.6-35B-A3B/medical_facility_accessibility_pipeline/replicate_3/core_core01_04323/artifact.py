import subprocess
import os
from prefect import flow, task

BASE_DIR = "/tmp/medical/data"

@task(retries=1)
def load_and_modify_facilities():
    """Ingest and format medical facility data from CSV into structured JSON."""
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:/data",
        "medical-facility-processor:latest",
        "load", "--dataset-id", "2", "--table-name", "JOT_",
        "--input", "/data/facilities.csv",
        "--output", "/data/table_data_2.json"
    ]
    subprocess.run(cmd, check=True)
    return "table_data_2.json"

@task(retries=1)
def geocode_facilities():
    """Geocode facility addresses using the HERE Maps API."""
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:/data",
        "medical-facility-processor:latest",
        "geocode", "--dataset-id", "2", "--column-name", "address",
        "--reconciliator-id", "geocodingHere",
        "--input", "/data/table_data_2.json",
        "--output", "/data/reconciled_table_2.json"
    ]
    subprocess.run(cmd, check=True)
    return "reconciled_table_2.json"

@task(retries=1)
def calc_distance_public_transport():
    """Compute distance from facilities to the nearest public transport stops."""
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:/data",
        "medical-facility-processor:latest",
        "calc-distance", "--extender-id", "spatialDistanceCalculator",
        "--target-layer", "public_transport", "--output-column", "distance_to_pt",
        "--input", "/data/reconciled_table_2.json",
        "--spatial-input", "/data/transport_stops.geojson",
        "--output", "/data/distance_pt_2.json"
    ]
    subprocess.run(cmd, check=True)
    return "distance_pt_2.json"

@task(retries=1)
def calc_distance_residential():
    """Compute distance from facilities to residential zones."""
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:/data",
        "medical-facility-processor:latest",
        "calc-distance", "--extender-id", "spatialDistanceCalculator",
        "--target-layer", "residential", "--output-column", "distance_to_residential",
        "--input", "/data/distance_pt_2.json",
        "--spatial-input", "/data/residential_areas.geojson",
        "--output", "/data/column_extended_2.json"
    ]
    subprocess.run(cmd, check=True)
    return "column_extended_2.json"

@task(retries=1)
def save_accessibility_data():
    """Save the final enriched accessibility dataset."""
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:/data",
        "medical-facility-processor:latest",
        "save", "--input", "/data/column_extended_2.json",
        "--output", "/data/enriched_data_2.csv"
    ]
    subprocess.run(cmd, check=True)
    return "enriched_data_2.csv"

@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline():
    # Schedule type: unknown. Deployment scheduling can be configured via `prefect deployment create` with a cron or interval expression.
    t1 = load_and_modify_facilities.submit()
    t2 = geocode_facilities.submit(upstream_tasks=[t1])
    t3 = calc_distance_public_transport.submit(upstream_tasks=[t2])
    t4 = calc_distance_residential.submit(upstream_tasks=[t3])
    t5 = save_accessibility_data.submit(upstream_tasks=[t4])

    # Gather results from the linear execution chain
    results = [t.result() for t in [t1, t2, t3, t4, t5]]
    return results

if __name__ == "__main__":
    medical_facility_accessibility_pipeline()