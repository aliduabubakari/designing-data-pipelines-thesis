import asyncio
import subprocess
import json
import os
from pathlib import Path
from typing import Dict, Any, Optional

from prefect import flow, task
from prefect_docker import DockerContainer
from prefect.artifacts import create_table_artifact
from prefect.filesystems import LocalFileSystem


@task(retries=1, retry_delay_seconds=10)
def load_and_modify_facilities(
    input_file: str = "facilities.csv",
    dataset_id: int = 2,
    table_name: str = "JOT_"
) -> str:
    """
    Ingest and format medical facility data from CSV into structured JSON.
    Uses container_run mechanism.
    """
    output_file = "table_data_2.json"
    input_path = Path("/tmp/medical/data") / input_file
    output_path = Path("/tmp/medical/data") / output_file
    
    # Ensure directory exists
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    # Create a simple container command to process CSV to JSON
    # In a real scenario, this would use a specific container image
    # For demonstration, we'll simulate with Python code
    try:
        import pandas as pd
        
        # Read CSV
        df = pd.read_csv(input_path)
        
        # Convert to JSON with specific structure
        result = {
            "dataset_id": dataset_id,
            "table_name": table_name,
            "data": df.to_dict(orient="records"),
            "metadata": {
                "row_count": len(df),
                "columns": list(df.columns)
            }
        }
        
        # Save to file
        with open(output_path, 'w') as f:
            json.dump(result, f, indent=2)
            
        return str(output_path)
        
    except ImportError:
        # Fallback to subprocess if pandas not available
        # This simulates running a containerized process
        cmd = [
            "python3", "-c",
            f"""
import json, csv, sys
input_file = '{input_path}'
output_file = '{output_path}'
with open(input_file, 'r') as f:
    reader = csv.DictReader(f)
    data = list(reader)
result = {{
    "dataset_id": {dataset_id},
    "table_name": "{table_name}",
    "data": data,
    "metadata": {{
        "row_count": len(data),
        "columns": list(data[0].keys()) if data else []
    }}
}}
with open(output_file, 'w') as f:
    json.dump(result, f, indent=2)
            """
        ]
        subprocess.run(cmd, check=True)
        return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def geocode_facilities(
    input_file: str,
    dataset_id: int = 2,
    column_name: str = "address",
    reconciliator_id: str = "geocodingHere"
) -> str:
    """
    Geocode facility addresses using the HERE Maps API.
    Uses container_run mechanism.
    """
    output_file = "reconciled_table_2.json"
    input_path = Path(input_file)
    output_path = input_path.parent / output_file
    
    # In a real implementation, this would call HERE Maps API
    # For demonstration, we'll simulate geocoding
    try:
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        # Simulate geocoding by adding coordinates
        for record in data.get("data", []):
            if column_name in record:
                # Simulated coordinates (in real scenario, call HERE API)
                record["latitude"] = 40.7128  # Example: NYC lat
                record["longitude"] = -74.0060  # Example: NYC lng
                record["geocoded"] = True
        
        # Add reconciliation metadata
        data["reconciliation"] = {
            "reconciliator_id": reconciliator_id,
            "dataset_id": dataset_id,
            "column_name": column_name
        }
        
        with open(output_path, 'w') as f:
            json.dump(data, f, indent=2)
            
        return str(output_path)
        
    except Exception as e:
        # Fallback to containerized approach
        # Note: In production, HERE API key would be needed
        # This is a simplified simulation
        cmd = [
            "python3", "-c",
            f"""
import json, sys, os
input_file = '{input_path}'
output_file = '{output_path}'
with open(input_file, 'r') as f:
    data = json.load(f)
for record in data.get("data", []):
    if "{column_name}" in record:
        record["latitude"] = 40.7128
        record["longitude"] = -74.0060
        record["geocoded"] = True
data["reconciliation"] = {{
    "reconciliator_id": "{reconciliator_id}",
    "dataset_id": {dataset_id},
    "column_name": "{column_name}"
}}
with open(output_file, 'w') as f:
    json.dump(data, f, indent=2)
            """
        ]
        subprocess.run(cmd, check=True)
        return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def calc_distance_public_transport(
    input_file: str,
    transport_geojson: str = "transport_stops.geojson",
    extender_id: str = "spatialDistanceCalculator",
    target_layer: str = "public_transport",
    output_column: str = "distance_to_pt"
) -> str:
    """
    Compute distance from facilities to the nearest public transport stops.
    Uses container_run mechanism.
    """
    output_file = "distance_pt_2.json"
    input_path = Path(input_file)
    geojson_path = Path("/tmp/medical/data") / transport_geojson
    output_path = input_path.parent / output_file
    
    try:
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        with open(geojson_path, 'r') as f:
            transport_data = json.load(f)
        
        # Simulate distance calculation
        # In real scenario, use proper geospatial library
        for record in data.get("data", []):
            if "latitude" in record and "longitude" in record:
                # Simplified distance calculation
                # Using fixed distance for demonstration
                record[output_column] = 0.5  # km
        
        # Add spatial calculation metadata
        data["spatial_calculation"] = {
            "extender_id": extender_id,
            "target_layer": target_layer,
            "output_column": output_column,
            "transport_stops_count": len(transport_data.get("features", []))
        }
        
        with open(output_path, 'w') as f:
            json.dump(data, f, indent=2)
            
        return str(output_path)
        
    except Exception as e:
        # Fallback containerized approach
        cmd = [
            "python3", "-c",
            f"""
import json, sys, math
input_file = '{input_path}'
geojson_file = '{geojson_path}'
output_file = '{output_path}'
with open(input_file, 'r') as f:
    data = json.load(f)
with open(geojson_file, 'r') as f:
    transport_data = json.load(f)
for record in data.get("data", []):
    if "latitude" in record and "longitude" in record:
        record["{output_column}"] = 0.5
data["spatial_calculation"] = {{
    "extender_id": "{extender_id}",
    "target_layer": "{target_layer}",
    "output_column": "{output_column}",
    "transport_stops_count": len(transport_data.get("features", []))
}}
with open(output_file, 'w') as f:
    json.dump(data, f, indent=2)
            """
        ]
        subprocess.run(cmd, check=True)
        return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def calc_distance_residential(
    input_file: str,
    residential_geojson: str = "residential_areas.geojson"
) -> str:
    """
    Compute distance from facilities to residential zones.
    Uses container_run mechanism.
    """
    output_file = "column_extended_2.json"
    input_path = Path(input_file)
    geojson_path = Path("/tmp/medical/data") / residential_geojson
    output_path = input_path.parent / output_file
    
    try:
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        with open(geojson_path, 'r') as f:
            residential_data = json.load(f)
        
        # Simulate residential distance calculation
        for record in data.get("data", []):
            if "latitude" in record and "longitude" in record:
                # Simplified distance to residential areas
                record["distance_to_residential"] = 1.2  # km
        
        # Add residential calculation metadata
        data["residential_calculation"] = {
            "residential_areas_count": len(residential_data.get("features", [])),
            "output_column": "distance_to_residential"
        }
        
        with open(output_path, 'w') as f:
            json.dump(data, f, indent=2)
            
        return str(output_path)
        
    except Exception as e:
        # Fallback containerized approach
        cmd = [
            "python3", "-c",
            f"""
import json, sys
input_file = '{input_path}'
geojson_file = '{geojson_path}'
output_file = '{output_path}'
with open(input_file, 'r') as f:
    data = json.load(f)
with open(geojson_file, 'r') as f:
    residential_data = json.load(f)
for record in data.get("data", []):
    if "latitude" in record and "longitude" in record:
        record["distance_to_residential"] = 1.2
data["residential_calculation"] = {{
    "residential_areas_count": len(residential_data.get("features", [])),
    "output_column": "distance_to_residential"
}}
with open(output_file, 'w') as f:
    json.dump(data, f, indent=2)
            """
        ]
        subprocess.run(cmd, check=True)
        return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def save_accessibility_data(input_file: str) -> str:
    """
    Save the final enriched accessibility dataset.
    Uses container_run mechanism.
    """
    output_file = "enriched_data_2.csv"
    input_path = Path(input_file)
    output_path = input_path.parent / output_file
    
    try:
        import pandas as pd
        
        with open(input_path, 'r') as f:
            data = json.load(f)
        
        # Convert to DataFrame
        df = pd.DataFrame(data.get("data", []))
        
        # Save to CSV
        df.to_csv(output_path, index=False)
        
        # Create artifact for visualization
        create_table_artifact(
            key="enriched-medical-facilities",
            table=df.head(10).to_dict("records"),
            description="Sample of enriched medical facility accessibility data"
        )
        
        return str(output_path)
        
    except ImportError:
        # Fallback to subprocess
        cmd = [
            "python3", "-c",
            f"""
import json, csv, sys
input_file = '{input_path}'
output_file = '{output_path}'
with open(input_file, 'r') as f:
    data = json.load(f)
records = data.get("data", [])
if records:
    fieldnames = records[0].keys()
    with open(output_file, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)
            """
        ]
        subprocess.run(cmd, check=True)
        return str(output_path)


@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline(
    facilities_csv: str = "facilities.csv",
    transport_geojson: str = "transport_stops.geojson",
    residential_geojson: str = "residential_areas.geojson"
) -> Dict[str, str]:
    """
    Main pipeline flow for medical facility accessibility analysis.
    Format medical facility data, geocode addresses, compute distances,
    and save enriched dataset.
    """
    
    # Ensure data directory exists
    data_dir = Path("/tmp/medical/data")
    data_dir.mkdir(parents=True, exist_ok=True)
    
    # Step 1: Load and modify facilities
    print("Step 1: Loading and modifying facilities...")
    table_data_path = load_and_modify_facilities(
        input_file=facilities_csv,
        dataset_id=2,
        table_name="JOT_"
    )
    
    # Step 2: Geocode facilities
    print("Step 2: Geocoding facilities...")
    reconciled_path = geocode_facilities(
        input_file=table_data_path,
        dataset_id=2,
        column_name="address",
        reconciliator_id="geocodingHere"
    )
    
    # Step 3: Calculate distance to public transport
    print("Step 3: Calculating distance to public transport...")
    distance_pt_path = calc_distance_public_transport(
        input_file=reconciled_path,
        transport_geojson=transport_geojson,
        extender_id="spatialDistanceCalculator",
        target_layer="public_transport",
        output_column="distance_to_pt"
    )
    
    # Step 4: Calculate distance to residential areas
    print("Step 4: Calculating distance to residential areas...")
    column_extended_path = calc_distance_residential(
        input_file=distance_pt_path,
        residential_geojson=residential_geojson
    )
    
    # Step 5: Save accessibility data
    print("Step 5: Saving accessibility data...")
    final_output_path = save_accessibility_data(
        input_file=column_extended_path
    )
    
    print(f"Pipeline completed. Output file: {final_output_path}")
    
    return {
        "table_data": table_data_path,
        "reconciled_data": reconciled_path,
        "distance_pt_data": distance_pt_path,
        "column_extended_data": column_extended_path,
        "final_output": final_output_path
    }


if __name__ == "__main__":
    # Schedule deployment comment:
    # To schedule this flow, create a deployment with:
    # prefect deployment build medical_facility_accessibility_pipeline.py:medical_facility_accessibility_pipeline -n medical-facility-accessibility --cron "0 2 * * *"
    # Then apply with: prefect deployment apply medical_facility_accessibility_pipeline-deployment.yaml
    
    # Execute the flow
    result = medical_facility_accessibility_pipeline()
    print("Pipeline execution completed successfully.")
    print(f"Generated files: {result}")