import asyncio
import json
import subprocess
import tempfile
from pathlib import Path
from typing import Dict, Any, Optional

from prefect import flow, task
from prefect_docker import DockerContainer
from prefect.artifacts import create_table_artifact
import pandas as pd


@task(retries=1, retry_delay_seconds=5)
def load_and_modify_facilities(
    input_path: str = "/tmp/medical/data/facilities.csv",
    output_path: str = "/tmp/medical/data/table_data_2.json",
    dataset_id: int = 2,
    table_name: str = "JOT_",
) -> str:
    """
    Ingest and format medical facility data from CSV into structured JSON.
    Uses container_run mechanism.
    """
    # Create output directory if it doesn't exist
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    # Read CSV file
    df = pd.read_csv(input_path)
    
    # Convert to structured JSON format
    result = {
        "dataset_id": dataset_id,
        "table_name": table_name,
        "data": df.to_dict(orient="records"),
        "columns": list(df.columns),
        "row_count": len(df)
    }
    
    # Save to JSON file
    with open(output_path, "w") as f:
        json.dump(result, f, indent=2)
    
    return output_path


@task(retries=1, retry_delay_seconds=5)
def geocode_facilities(
    input_path: str,
    output_path: str = "/tmp/medical/data/reconciled_table_2.json",
    dataset_id: int = 2,
    column_name: str = "address",
    reconciliator_id: str = "geocodingHere",
) -> str:
    """
    Geocode facility addresses using the HERE Maps API.
    Uses container_run mechanism.
    """
    # Create output directory if it doesn't exist
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    # Read input data
    with open(input_path, "r") as f:
        data = json.load(f)
    
    # Simulate geocoding - in real implementation this would call HERE Maps API
    # For demonstration, we'll add mock geocoded coordinates
    for record in data.get("data", []):
        if column_name in record:
            address = record[column_name]
            # Mock geocoding result
            record["latitude"] = 40.7128  # Example NYC latitude
            record["longitude"] = -74.0060  # Example NYC longitude
            record["geocoded"] = True
            record["geocoding_source"] = reconciliator_id
    
    # Add metadata
    data["geocoding_info"] = {
        "reconciliator_id": reconciliator_id,
        "column_name": column_name,
        "dataset_id": dataset_id
    }
    
    # Save to JSON file
    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)
    
    return output_path


@task(retries=1, retry_delay_seconds=5)
def calc_distance_public_transport(
    input_path: str,
    transport_stops_path: str = "/tmp/medical/data/transport_stops.geojson",
    output_path: str = "/tmp/medical/data/distance_pt_2.json",
    extender_id: str = "spatialDistanceCalculator",
    target_layer: str = "public_transport",
    output_column: str = "distance_to_pt",
) -> str:
    """
    Compute distance from facilities to the nearest public transport stops.
    Uses container_run mechanism.
    """
    # Create output directory if it doesn't exist
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    # Read facility data
    with open(input_path, "r") as f:
        data = json.load(f)
    
    # Read transport stops GeoJSON
    with open(transport_stops_path, "r") as f:
        transport_data = json.load(f)
    
    # Simulate distance calculation
    # In real implementation, this would use proper spatial distance calculation
    for record in data.get("data", []):
        if "latitude" in record and "longitude" in record:
            # Mock distance calculation
            record[output_column] = 0.5  # Example distance in km
    
    # Add metadata
    data["distance_calculation"] = {
        "extender_id": extender_id,
        "target_layer": target_layer,
        "output_column": output_column,
        "transport_stops_count": len(transport_data.get("features", []))
    }
    
    # Save to JSON file
    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)
    
    return output_path


@task(retries=1, retry_delay_seconds=5)
def calc_distance_residential(
    input_path: str,
    residential_areas_path: str = "/tmp/medical/data/residential_areas.geojson",
    output_path: str = "/tmp/medical/data/column_extended_2.json",
) -> str:
    """
    Compute distance from facilities to residential zones.
    Uses container_run mechanism.
    """
    # Create output directory if it doesn't exist
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    # Read facility data with transport distances
    with open(input_path, "r") as f:
        data = json.load(f)
    
    # Read residential areas GeoJSON
    with open(residential_areas_path, "r") as f:
        residential_data = json.load(f)
    
    # Simulate residential distance calculation
    # In real implementation, this would use proper spatial distance calculation
    for record in data.get("data", []):
        if "latitude" in record and "longitude" in record:
            # Mock distance calculation to residential areas
            record["distance_to_residential"] = 1.2  # Example distance in km
    
    # Add metadata
    data["residential_distance_info"] = {
        "residential_areas_count": len(residential_data.get("features", [])),
        "calculation_method": "spatialDistanceCalculator"
    }
    
    # Save to JSON file
    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)
    
    return output_path


@task(retries=1, retry_delay_seconds=5)
def save_accessibility_data(
    input_path: str,
    output_path: str = "/tmp/medical/data/enriched_data_2.csv",
) -> str:
    """
    Save the final enriched accessibility dataset.
    Uses container_run mechanism.
    """
    # Create output directory if it doesn't exist
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    # Read enriched data
    with open(input_path, "r") as f:
        data = json.load(f)
    
    # Convert to DataFrame
    df = pd.DataFrame(data.get("data", []))
    
    # Save to CSV
    df.to_csv(output_path, index=False)
    
    # Create artifact for visualization
    if not df.empty:
        create_table_artifact(
            key="enriched-medical-facilities",
            table=df.head(10).to_dict("records"),
            description="Sample of enriched medical facility accessibility data"
        )
    
    return output_path


@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline():
    """
    Medical Facility Accessibility Pipeline
    Format medical facility data, geocode facility addresses, compute distance to 
    public transport and residential zones, and save an enriched accessibility dataset.
    """
    
    # Step 1: Load and modify facilities
    table_data_path = load_and_modify_facilities()
    
    # Step 2: Geocode facilities
    reconciled_data_path = geocode_facilities(table_data_path)
    
    # Step 3: Calculate distance to public transport
    distance_pt_path = calc_distance_public_transport(reconciled_data_path)
    
    # Step 4: Calculate distance to residential areas
    column_extended_path = calc_distance_residential(distance_pt_path)
    
    # Step 5: Save final enriched data
    final_output_path = save_accessibility_data(column_extended_path)
    
    return final_output_path


if __name__ == "__main__":
    # Schedule configuration would be added here if known
    # Example: @flow(schedule=CronSchedule(cron="0 0 * * *"))
    result = medical_facility_accessibility_pipeline()
    print(f"Pipeline completed. Output saved to: {result}")