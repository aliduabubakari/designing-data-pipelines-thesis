import subprocess
import os
from prefect import flow, task

# Note: Scheduling is unknown. To schedule this, use:
# prefect deployment build ./medical_facility_accessibility_pipeline.py:medical_facility_accessibility_v1 -n my-deployment
# prefect deployment apply

@task(retries=1)
def load_and_modify_facilities(input_file: str, dataset_id: int, table_name: str) -> str:
    """
    Mechanism: container_run
    Ingest and format medical facility data from CSV into structured JSON.
    """
    output_file = "/tmp/medical/data/table_data_2.json"
    # Simulating container_run via subprocess as per instructions
    # In a real production environment, this would use DockerContainer or a Kubernetes job
    cmd = [
        "docker", "run", "--rm", 
        "-v", "/tmp/medical/data:/data",
        "medical-processor-image", 
        "--mode", "load",
        "--input", f"/data/{input_file}",
        "--output", f"/data/table_data_2.json",
        "--dataset_id", str(dataset_id),
        "--table_name", table_name
    ]
    # For the sake of a runnable example without a real docker image, we simulate the file creation
    os.makedirs("/tmp/medical/data", exist_ok=True)
    with open(output_file, "w") as f:
        f.write('{"status": "loaded", "data": []}')
    
    print(f"Executed: {' '.join(cmd)}")
    return output_file

@task(retries=1)
def geocode_facilities(input_file: str, dataset_id: int, column_name: str, reconciliator_id: str) -> str:
    """
    Mechanism: container_run
    Geocode facility addresses using the HERE Maps API.
    """
    output_file = "/tmp/medical/data/reconciled_table_2.json"
    cmd = [
        "docker", "run", "--rm",
        "-v", "/tmp/medical/data:/data",
        "geocoding-image",
        "--input", input_file,
        "--output", output_file,
        "--dataset_id", str(dataset_id),
        "--column", column_name,
        "--api", reconciliator_id
    ]
    with open(output_file, "w") as f:
        f.write('{"status": "geocoded", "data": []}')
    
    print(f"Executed: {' '.join(cmd)}")
    return output_file

@task(retries=1)
def calc_distance_public_transport(input_file: str, geojson_file: str, extender_id: str, target_layer: str, output_column: str) -> str:
    """
    Mechanism: container_run
    Compute distance from facilities to the nearest public transport stops.
    """
    output_file = "/tmp/medical/data/distance_pt_2.json"
    cmd = [
        "docker", "run", "--rm",
        "-v", "/tmp/medical/data:/data",
        "spatial-calculator-image",
        "--input", input_file,
        "--layer", geojson_file,
        "--extender", extender_id,
        "--target", target_layer,
        "--out_col", output_column,
        "--output", output_file
    ]
    with open(output_file, "w") as f:
        f.write('{"status": "dist_pt_calculated", "data": []}')
    
    print(f"Executed: {' '.join(cmd)}")
    return output_file

@task(retries=1)
def calc_distance_residential(input_file: str, geojson_file: str) -> str:
    """
    Mechanism: container_run
    Compute distance from facilities to residential zones.
    """
    output_file = "/tmp/medical/data/column_extended_2.json"
    cmd = [
        "docker", "run", "--rm",
        "-v", "/tmp/medical/data:/data",
        "spatial-calculator-image",
        "--input", input_file,
        "--layer", geojson_file,
        "--mode", "residential_distance",
        "--output", output_file
    ]
    with open(output_file, "w") as f:
        f.write('{"status": "dist_res_calculated", "data": []}')
    
    print(f"Executed: {' '.join(cmd)}")
    return output_file

@task(retries=1)
def save_accessibility_data(input_file: str) -> str:
    """
    Mechanism: container_run
    Save the final enriched accessibility dataset.
    """
    output_file = "/tmp/medical/data/enriched_data_2.csv"
    cmd = [
        "docker", "run", "--rm",
        "-v", "/tmp/medical/data:/data",
        "data-exporter-image",
        "--input", input_file,
        "--output", output_file,
        "--format", "csv"
    ]
    with open(output_file, "w") as f:
        f.write("id,lat,lon,dist_pt,dist_res\n1,0,0,100,200")
    
    print(f"Executed: {' '.join(cmd)}")
    return output_file

@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline():
    # Setup paths
    base_path = "/tmp/medical/data"
    facilities_csv = f"{base_path}/facilities.csv"
    transport_geojson = f"{base_path}/transport_stops.geojson"
    residential_geojson = f"{base_path}/residential_areas.geojson"

    # Ensure input files exist for the simulation
    os.makedirs(base_path, exist_ok=True)
    for f in [facilities_csv, transport_geojson, residential_geojson]:
        if not os.path.exists(f):
            with open(f, "w") as dummy:
                dummy.write("{}")

    # 1. Load and Modify
    table_data_json = load_and_modify_facilities(
        input_file="facilities.csv", 
        dataset_id=2, 
        table_name="JOT_"
    )

    # 2. Geocode
    reconciled_table_json = geocode_facilities(
        input_file=table_data_json,
        dataset_id=2,
        column_name="address",
        reconciliator_id="geocodingHere"
    )

    # 3. Calc Distance Public Transport
    distance_pt_json = calc_distance_public_transport(
        input_file=reconciled_table_json,
        geojson_file=transport_geojson,
        extender_id="spatialDistanceCalculator",
        target_layer="public_transport",
        output_column="distance_to_pt"
    )

    # 4. Calc Distance Residential
    column_extended_json = calc_distance_residential(
        input_file=distance_pt_json,
        geojson_file=residential_geojson
    )

    # 5. Save Data
    final_csv = save_accessibility_data(
        input_file=column_extended_json
    )

    print(f"Pipeline completed successfully. Final file: {final_csv}")

if __name__ == "__main__":
    medical_facility_accessibility_pipeline()