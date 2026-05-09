import subprocess
from prefect import flow, task

# Configuration
BASE_DIR = "/tmp/medical/data"
CONTAINER_IMAGE = "medical-facility-processor:latest"


@task(retries=1)
def load_and_modify_facilities() -> str:
    """Ingest and format medical facility data from CSV into structured JSON."""
    output_path = f"{BASE_DIR}/table_data_2.json"
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:{BASE_DIR}",
        CONTAINER_IMAGE,
        "/app/load",
        "--input", f"{BASE_DIR}/facilities.csv",
        "--output", output_path,
        "--dataset_id", "2",
        "--table_name", "JOT_"
    ]
    subprocess.run(cmd, check=True)
    return output_path


@task(retries=1)
def geocode_facilities(input_path: str) -> str:
    """Geocode facility addresses using the HERE Maps API."""
    output_path = f"{BASE_DIR}/reconciled_table_2.json"
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:{BASE_DIR}",
        CONTAINER_IMAGE,
        "/app/geocode",
        "--input", input_path,
        "--output", output_path,
        "--dataset_id", "2",
        "--column_name", "address",
        "--reconciliator_id", "geocodingHere"
    ]
    subprocess.run(cmd, check=True)
    return output_path


@task(retries=1)
def calc_distance_public_transport(input_path: str) -> str:
    """Compute distance from facilities to the nearest public transport stops."""
    output_path = f"{BASE_DIR}/distance_pt_2.json"
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:{BASE_DIR}",
        CONTAINER_IMAGE,
        "/app/calc_dist",
        "--input", input_path,
        "--geojson", f"{BASE_DIR}/transport_stops.geojson",
        "--output", output_path,
        "--extender_id", "spatialDistanceCalculator",
        "--target_layer", "public_transport",
        "--output_column", "distance_to_pt"
    ]
    subprocess.run(cmd, check=True)
    return output_path


@task(retries=1)
def calc_distance_residential(input_path: str) -> str:
    """Compute distance from facilities to residential zones."""
    output_path = f"{BASE_DIR}/column_extended_2.json"
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:{BASE_DIR}",
        CONTAINER_IMAGE,
        "/app/calc_dist",
        "--input", input_path,
        "--geojson", f"{BASE_DIR}/residential_areas.geojson",
        "--output", output_path,
        "--mode", "residential_distance"
    ]
    subprocess.run(cmd, check=True)
    return output_path


@task(retries=1)
def save_accessibility_data(input_path: str) -> str:
    """Save the final enriched accessibility dataset."""
    output_path = f"{BASE_DIR}/enriched_data_2.csv"
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{BASE_DIR}:{BASE_DIR}",
        CONTAINER_IMAGE,
        "/app/save",
        "--input", input_path,
        "--output", output_path
    ]
    subprocess.run(cmd, check=True)
    return output_path


@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline():
    """
    Medical Facility Accessibility Pipeline.
    
    Note: Schedule type is unknown. When deploying to Prefect Cloud/Server,
    configure a schedule via flow.deploy() or the UI (e.g., schedule=Cron("0 2 * * *")).
    For parallelism in other pipelines, use task.submit() and prefect.gather().
    """
    step1 = load_and_modify_facilities()
    step2 = geocode_facilities(step1)
    step3 = calc_distance_public_transport(step2)
    step4 = calc_distance_residential(step3)
    step5 = save_accessibility_data(step4)
    
    return step5


if __name__ == "__main__":
    medical_facility_accessibility_pipeline()