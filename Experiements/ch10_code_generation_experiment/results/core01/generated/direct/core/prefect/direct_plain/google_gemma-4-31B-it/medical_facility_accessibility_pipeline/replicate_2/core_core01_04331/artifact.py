import subprocess
from prefect import flow, task

# Configuration for the pipeline
WORKSPACE_DIR = "/tmp/medical/data"
CONTAINER_IMAGE = "medical-accessibility-tool:latest"  # Assumed image name for the container_run mechanism

def run_container_command(image: str, command: list):
    """
    Helper to execute a container run as per the 'container_run' mechanism.
    Maps the local workspace to the container for file persistence.
    """
    full_command = [
        "docker", "run", "--rm",
        "-v", f"{WORKSPACE_DIR}:/data",
        "-w", "/data",
        image
    ] + command
    
    result = subprocess.run(full_command, capture_output=True, text=True, check=True)
    return result.stdout

@task(retries=1)
def load_and_modify_facilities(dataset_id: int, table_name: str):
    """
    Ingest and format medical facility data from CSV into structured JSON.
    """
    # Mechanism: container_run
    # Inputs: facilities.csv -> Outputs: table_data_2.json
    cmd = ["python", "load_modify.py", "--dataset_id", str(dataset_id), "--table_name", table_name]
    run_container_command(CONTAINER_IMAGE, cmd)
    return "table_data_2.json"

@task(retries=1)
def geocode_facilities(input_file: str, dataset_id: int, column_name: str, reconciliator_id: str):
    """
    Geocode facility addresses using the HERE Maps API.
    """
    # Mechanism: container_run
    # Inputs: table_data_2.json -> Outputs: reconciled_table_2.json
    cmd = [
        "python", "geocode.py", 
        "--input", input_file, 
        "--dataset_id", str(dataset_id), 
        "--column", column_name, 
        "--reconciliator", reconciliator_id
    ]
    run_container_command(CONTAINER_IMAGE, cmd)
    return "reconciled_table_2.json"

@task(retries=1)
def calc_distance_public_transport(input_file: str, geojson_file: str, extender_id: str, target_layer: str, output_column: str):
    """
    Compute distance from facilities to the nearest public transport stops.
    """
    # Mechanism: container_run
    # Inputs: reconciled_table_2.json, transport_stops.geojson -> Outputs: distance_pt_2.json
    cmd = [
        "python", "spatial_calc.py", 
        "--input", input_file, 
        "--layer", geojson_file, 
        "--extender", extender_id, 
        "--target", target_layer, 
        "--column", output_column
    ]
    run_container_command(CONTAINER_IMAGE, cmd)
    return "distance_pt_2.json"

@task(retries=1)
def calc_distance_residential(input_file: str, geojson_file: str):
    """
    Compute distance from facilities to residential zones.
    """
    # Mechanism: container_run
    # Inputs: distance_pt_2.json, residential_areas.geojson -> Outputs: column_extended_2.json
    cmd = [
        "python", "spatial_calc.py", 
        "--input", input_file, 
        "--layer", geojson_file, 
        "--target", "residential"
    ]
    run_container_command(CONTAINER_IMAGE, cmd)
    return "column_extended_2.json"

@task(retries=1)
def save_accessibility_data(input_file: str):
    """
    Save the final enriched accessibility dataset.
    """
    # Mechanism: container_run
    # Inputs: column_extended_2.json -> Outputs: enriched_data_2.csv
    cmd = ["python", "save_data.py", "--input", input_file]
    run_container_command(CONTAINER_IMAGE, cmd)
    return "enriched_data_2.csv"

@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline():
    """
    Orchestration flow for Medical Facility Accessibility Pipeline.
    Topology: Linear.
    """
    # Step 1: Load and Modify
    table_data = load_and_modify_facilities(
        dataset_id=2, 
        table_name="JOT_"
    )

    # Step 2: Geocode
    reconciled_data = geocode_facilities(
        input_file=table_data, 
        dataset_id=2, 
        column_name="address", 
        reconciliator_id="geocodingHere"
    )

    # Step 3: Distance to Public Transport
    dist_pt_data = calc_distance_public_transport(
        input_file=reconciled_data, 
        geojson_file="transport_stops.geojson", 
        extender_id="spatialDistanceCalculator", 
        target_layer="public_transport", 
        output_column="distance_to_pt"
    )

    # Step 4: Distance to Residential
    extended_data = calc_distance_residential(
        input_file=dist_pt_data, 
        geojson_file="residential_areas.geojson"
    )

    # Step 5: Save Final Dataset
    final_output = save_accessibility_data(
        input_file=extended_data
    )

    return final_output

if __name__ == "__main__":
    # To schedule this flow, create a deployment:
    # prefect deployment describe medical_facility_accessibility_v1
    # Or use: flow.serve(cron="0 0 * * *") for daily execution.
    medical_facility_accessibility_pipeline()