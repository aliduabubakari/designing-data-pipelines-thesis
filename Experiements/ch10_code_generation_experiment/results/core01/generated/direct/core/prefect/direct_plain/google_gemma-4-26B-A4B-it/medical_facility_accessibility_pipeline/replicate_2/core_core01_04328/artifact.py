import subprocess
import json
import os
from prefect import flow, task

# Note: Scheduling is unknown. To schedule this, use:
# prefect deployment build ./medical_facility_accessibility_pipeline.py:medical_facility_accessibility_v1 -n my-deployment
# prefect deployment apply

@task(retries=1)
def load_and_modify_facilities(input_file: str, dataset_id: int, table_name: str) -> str:
    """
    Mechanism: container_run
    Objective: Ingest and format medical facility data from CSV into structured JSON.
    """
    output_file = "/tmp/medical/data/table_data_2.json"
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    
    # Simulating container_run via subprocess
    # In a real production environment, this would call 'docker run ...'
    command = [
        "python3", "-c",
        f"import json; data = {{'dataset_id': {dataset_id}, 'table': '{table_name}', 'source': '{input_file}'}}; "
        f"with open('{output_file}', 'w') as f: json.dump(data, f)"
    ]
    subprocess.run(command, check=True)
    return output_file

@task(retries=1)
def geocode_facilities(input_json: str, dataset_id: int, column_name: str, reconciliator_id: str) -> str:
    """
    Mechanism: container_run
    Objective: Geocode facility addresses using the HERE Maps API.
    """
    output_file = "/tmp/medical/data/reconciled_table_2.json"
    
    # Simulating container_run
    command = [
        "python3", "-c",
        f"import json; data = {{'input': '{input_json}', 'reconciliator': '{reconciliator_id}', 'col': '{column_name}'}}; "
        f"with open('{output_file}', 'w') as f: json.dump(data, f)"
    ]
    subprocess.run(command, check=True)
    return output_file

@task(retries=1)
def calc_distance_public_transport(
    input_json: str, 
    geojson_input: str, 
    extender_id: str, 
    target_layer: str, 
    output_column: str
) -> str:
    """
    Mechanism: container_run
    Objective: Compute distance from facilities to the nearest public transport stops.
    """
    output_file = "/tmp/medical/data/distance_pt_2.json"
    
    # Simulating container_run
    command = [
        "python3", "-c",
        f"import json; data = {{'input': '{input_json}', 'layer': '{target_layer}', 'out_col': '{output_column}'}}; "
        f"with open('{output_file}', 'w') as f: json.dump(data, f)"
    ]
    subprocess.run(command, check=True)
    return output_file

@task(retries=1)
def calc_distance_residential(input_json: str, geojson_input: str) -> str:
    """
    Mechanism: container_run
    Objective: Compute distance from facilities to residential zones.
    """
    output_file = "/tmp/medical/data/column_extended_2.json"
    
    # Simulating container_run
    command = [
        "python3", "-c",
        f"import json; data = {{'input': '{input_json}', 'residential_layer': '{geojson_input}'}}; "
        f"with open('{output_file}', 'w') as f: json.dump(data, f)"
    ]
    subprocess.run(command, check=True)
    return output_file

@task(retries=1)
def save_accessibility_data(input_json: str) -> str:
    """
    Mechanism: container_run
    Objective: Save the final enriched accessibility dataset.
    """
    output_file = "/tmp/medical/data/enriched_data_2.csv"
    
    # Simulating container_run
    command = [
        "python3", "-c",
        f"import json; data = {{'input': '{input_json}'}}; "
        f"with open('{output_file}', 'w') as f: f.write('id,lat,lon,dist_pt,dist_res\\n1,0,0,10,20')"
    ]
    subprocess.run(command, check=True)
    return output_file

@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_v1():
    """
    Main orchestration flow for the Medical Facility Accessibility Pipeline.
    """
    # Inputs / Constants
    facilities_csv = "/tmp/medical/data/facilities.csv"
    transport_stops_geojson = "/tmp/medical/data/transport_stops.geojson"
    residential_areas_geojson = "/tmp/medical/data/residential_areas.geojson"
    
    # Ensure input files exist for the simulation to work
    os.makedirs("/tmp/medical/data", exist_ok=True)
    with open(facilities_csv, "w") as f:
        f.write("id,address\n1,123 Main St")
    with open(transport_stops_geojson, "w") as f:
        f.write("{}")
    with open(residential_areas_geojson, "w") as f:
        f.write("{}")

    # 1. Load and Modify
    table_data_json = load_and_modify_facilities.submit(
        input_file=facilities_csv,
        dataset_id=2,
        table_name="JOT_"
    )

    # 2. Geocode
    reconciled_table_json = geocode_facilities.submit(
        input_json=table_data_json,
        dataset_id=2,
        column_name="address",
        reconciliator_id="geocodingHere"
    )

    # 3. Calc Distance Public Transport
    distance_pt_json = calc_distance_public_transport.submit(
        input_json=reconciled_table_json,
        geojson_input=transport_stops_geojson,
        extender_id="spatialDistanceCalculator",
        target_layer="public_transport",
        output_column="distance_to_pt"
    )

    # 4. Calc Distance Residential
    column_extended_json = calc_distance_residential.submit(
        input_json=distance_pt_json,
        geojson_input=residential_areas_geojson
    )

    # 5. Save Data
    final_csv = save_accessibility_data.submit(
        input_json=column_extended_json
    )

    # Gather results
    result_path = final_csv.result()
    print(f"Pipeline completed successfully. Final file: {result_path}")

if __name__ == "__main__":
    medical_facility_accessibility_v1()