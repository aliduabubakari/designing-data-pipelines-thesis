import subprocess
from prefect import flow, task

# Configuration for the pipeline
WORKSPACE_DIR = "/tmp/medical/data"
IMAGE_NAME = "medical_facility_processor:latest"  # Assumed image containing the logic

def run_container_task(task_name: str, inputs: list, outputs: list, params: dict):
    """
    Helper to simulate Mechanism: container_run using subprocess.
    In a production environment, this would use prefect-docker or a Kubernetes pod.
    """
    # Constructing a command that represents the container execution
    # Example: docker run -v /tmp/medical/data:/data medical_facility_processor:latest task_name --param1 val1 ...
    cmd = [
        "docker", "run", "--rm", 
        "-v", f"{WORKSPACE_DIR}:/data", 
        IMAGE_NAME, 
        task_name
    ]
    
    # Add inputs and outputs as arguments
    for inp in inputs:
        cmd.extend(["--input", f"/data/{inp}"])
    for outp in outputs:
        cmd.extend(["--output", f"/data/{outp}"])
    
    # Add parameters
    for key, value in params.items():
        cmd.extend([f"--{key}", str(value)])

    # For the sake of this executable module, we log the command. 
    # In a real environment, subprocess.run(cmd, check=True) would be called.
    print(f"Executing container task {task_name} with command: {' '.join(cmd)}")
    # subprocess.run(cmd, check=True) 
    return True

@task(retries=1)
def load_and_modify_facilities():
    """Ingest and format medical facility data from CSV into structured JSON."""
    params = {"dataset_id": 2, "table_name": "JOT_"}
    inputs = ["facilities.csv"]
    outputs = ["table_data_2.json"]
    run_container_task("load_and_modify_facilities", inputs, outputs, params)
    return "table_data_2.json"

@task(retries=1)
def geocode_facilities(input_file: str):
    """Geocode facility addresses using the HERE Maps API."""
    params = {
        "dataset_id": 2, 
        "column_name": "address", 
        "reconciliator_id": "geocodingHere"
    }
    inputs = [input_file]
    outputs = ["reconciled_table_2.json"]
    run_container_task("geocode_facilities", inputs, outputs, params)
    return "reconciled_table_2.json"

@task(retries=1)
def calc_distance_public_transport(input_file: str):
    """Compute distance from facilities to the nearest public transport stops."""
    params = {
        "extender_id": "spatialDistanceCalculator", 
        "target_layer": "public_transport", 
        "output_column": "distance_to_pt"
    }
    inputs = [input_file, "transport_stops.geojson"]
    outputs = ["distance_pt_2.json"]
    run_container_task("calc_distance_public_transport", inputs, outputs, params)
    return "distance_pt_2.json"

@task(retries=1)
def calc_distance_residential(input_file: str):
    """Compute distance from facilities to residential zones."""
    params = {"target_layer": "residential_zones"}
    inputs = [input_file, "residential_areas.geojson"]
    outputs = ["column_extended_2.json"]
    run_container_task("calc_distance_residential", inputs, outputs, params)
    return "column_extended_2.json"

@task(retries=1)
def save_accessibility_data(input_file: str):
    """Save the final enriched accessibility dataset."""
    params = {}
    inputs = [input_file]
    outputs = ["enriched_data_2.csv"]
    run_container_task("save_accessibility_data", inputs, outputs, params)
    return "enriched_data_2.csv"

@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline():
    """
    Orchestration flow for Medical Facility Accessibility.
    Topology: Linear batch processing.
    """
    # Step 1: Load and Modify
    table_data = load_and_modify_facilities()
    
    # Step 2: Geocode
    reconciled_data = geocode_facilities(table_data)
    
    # Step 3: Distance to Public Transport
    dist_pt_data = calc_distance_public_transport(reconciled_data)
    
    # Step 4: Distance to Residential
    extended_data = calc_distance_residential(dist_pt_data)
    
    # Step 5: Save Final Dataset
    final_output = save_accessibility_data(extended_data)
    
    return final_output

if __name__ == "__main__":
    # To schedule this flow, create a deployment:
    # prefect deployment build medical_facility_accessibility_pipeline.py:medical_facility_accessibility_pipeline -n accessibility-deployment
    # Then use `prefect deployment schedule` to set the cron/interval.
    medical_facility_accessibility_pipeline()