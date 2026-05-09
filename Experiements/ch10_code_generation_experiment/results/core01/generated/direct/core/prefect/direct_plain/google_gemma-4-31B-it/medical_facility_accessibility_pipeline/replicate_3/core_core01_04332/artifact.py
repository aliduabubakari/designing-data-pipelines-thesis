import subprocess
from prefect import flow, task

# Constants for filesystem paths and parameters
WORKSPACE = "/tmp/medical/data"
FACILITIES_CSV = f"{WORKSPACE}/facilities.csv"
TABLE_DATA_JSON = f"{WORKSPACE}/table_data_2.json"
RECONCILED_TABLE_JSON = f"{WORKSPACE}/reconciled_table_2.json"
DISTANCE_PT_JSON = f"{WORKSPACE}/distance_pt_2.json"
COLUMN_EXTENDED_JSON = f"{WORKSPACE}/column_extended_2.json"
ENRICHED_DATA_CSV = f"{WORKSPACE}/enriched_data_2.csv"
TRANSPORT_STOPS_GEOJSON = f"{WORKSPACE}/transport_stops.geojson"
RESIDENTIAL_AREAS_GEOJSON = f"{WORKSPACE}/residential_areas.geojson"

def run_container(image: str, command: list):
    """
    Helper to simulate container_run mechanism using subprocess.
    In a production environment, this would use prefect-docker or a Kubernetes pod.
    """
    full_cmd = ["docker", "run", "--rm", "-v", f"{WORKSPACE}:{WORKSPACE}"] + [image] + command
    result = subprocess.run(full_cmd, capture_output=True, text=True, check=True)
    return result.stdout

@task(retries=1)
def load_and_modify_facilities():
    """Ingest and format medical facility data from CSV into structured JSON."""
    print("Executing load_and_modify_facilities...")
    # Mechanism: container_run
    # Params: dataset_id=2, table_name=JOT_
    cmd = ["python", "process_data.py", "--input", FACILITIES_CSV, "--output", TABLE_DATA_JSON, "--dataset_id", "2", "--table_name", "JOT_"]
    run_container("medical-pipeline/data-loader:latest", cmd)
    return TABLE_DATA_JSON

@task(retries=1)
def geocode_facilities(input_file: str):
    """Geocode facility addresses using the HERE Maps API."""
    print("Executing geocode_facilities...")
    # Mechanism: container_run
    # Params: dataset_id=2, column_name=address, reconciliator_id=geocodingHere
    cmd = ["python", "geocode.py", "--input", input_file, "--output", RECONCILED_TABLE_JSON, "--dataset_id", "2", "--column", "address", "--reconciliator", "geocodingHere"]
    run_container("medical-pipeline/geocoder:latest", cmd)
    return RECONCILED_TABLE_JSON

@task(retries=1)
def calc_distance_public_transport(input_file: str):
    """Compute distance from facilities to the nearest public transport stops."""
    print("Executing calc_distance_public_transport...")
    # Mechanism: container_run
    # Params: extender_id=spatialDistanceCalculator, target_layer=public_transport, output_column=distance_to_pt
    cmd = [
        "python", "spatial_calc.py", 
        "--input", input_file, 
        "--layer", TRANSPORT_STOPS_GEOJSON, 
        "--output", DISTANCE_PT_JSON, 
        "--extender", "spatialDistanceCalculator", 
        "--target", "public_transport", 
        "--column", "distance_to_pt"
    ]
    run_container("medical-pipeline/spatial-engine:latest", cmd)
    return DISTANCE_PT_JSON

@task(retries=1)
def calc_distance_residential(input_file: str):
    """Compute distance from facilities to residential zones."""
    print("Executing calc_distance_residential...")
    # Mechanism: container_run
    cmd = ["python", "spatial_calc.py", "--input", input_file, "--layer", RESIDENTIAL_AREAS_GEOJSON, "--output", COLUMN_EXTENDED_JSON]
    run_container("medical-pipeline/spatial-engine:latest", cmd)
    return COLUMN_EXTENDED_JSON

@task(retries=1)
def save_accessibility_data(input_file: str):
    """Save the final enriched accessibility dataset."""
    print("Executing save_accessibility_data...")
    # Mechanism: container_run
    cmd = ["python", "exporter.py", "--input", input_file, "--output", ENRICHED_DATA_CSV]
    run_container("medical-pipeline/exporter:latest", cmd)
    return ENRICHED_DATA_CSV

@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline():
    """
    Orchestration flow for Medical Facility Accessibility Pipeline.
    Topology: Linear
    """
    # Step 1: Load and Modify
    table_data = load_and_modify_facilities().submit()
    
    # Step 2: Geocode (Depends on Step 1)
    reconciled_data = geocode_facilities(table_data).submit()
    
    # Step 3: Distance to Public Transport (Depends on Step 2)
    dist_pt_data = calc_distance_public_transport(reconciled_data).submit()
    
    # Step 4: Distance to Residential (Depends on Step 3)
    extended_data = calc_distance_residential(dist_pt_data).submit()
    
    # Step 5: Save Final Data (Depends on Step 4)
    final_output = save_accessibility_data(extended_data).submit()
    
    return final_output.result()

# Note: To schedule this flow, create a deployment:
# prefect deployment describe 'medical_facility_accessibility_v1'
# Or use: flow.serve(cron="0 0 * * *") for daily execution.

if __name__ == "__main__":
    medical_facility_accessibility_pipeline()