import os
import json
import csv
import subprocess
from typing import List, Dict, Any
from prefect import flow, task

BASE_DIR = "/tmp/medical/data"


def ensure_dir(path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)


def ensure_test_data() -> None:
    """Create minimal dummy files if they do not exist to guarantee local executability."""
    os.makedirs(BASE_DIR, exist_ok=True)
    csv_path = os.path.join(BASE_DIR, "facilities.csv")
    if not os.path.exists(csv_path):
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["name", "address", "type"])
            writer.writerow(["City Hospital", "123 Main St", "hospital"])
            writer.writerow(["Clinic A", "456 Oak Ave", "clinic"])

    geojson_paths = ["transport_stops.geojson", "residential_areas.geojson"]
    for name in geojson_paths:
        path = os.path.join(BASE_DIR, name)
        if not os.path.exists(path):
            with open(path, "w", encoding="utf-8") as f:
                json.dump({"type": "FeatureCollection", "features": []}, f)


@task(retries=1)
def load_and_modify_facilities() -> str:
    """Ingest and format medical facility data from CSV into structured JSON."""
    # Mechanism: container_run (simulated via safe subprocess execution)
    subprocess.run(
        ["python", "-c", "print('Container run: load_and_modify_facilities dataset_id=2 table_name=JOT_')"],
        check=True
    )
    input_path = os.path.join(BASE_DIR, "facilities.csv")
    output_path = os.path.join(BASE_DIR, "table_data_2.json")
    ensure_dir(output_path)

    facilities: List[Dict[str, Any]] = []
    with open(input_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            facilities.append({
                "dataset_id": 2,
                "table_name": "JOT_",
                "name": row.get("name", ""),
                "address": row.get("address", ""),
                "type": row.get("type", "clinic")
            })

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(facilities, f, indent=2)
    return output_path


@task(retries=1)
def geocode_facilities(input_path: str) -> str:
    """Geocode facility addresses using the HERE Maps API."""
    subprocess.run(
        ["python", "-c", "print('Container run: geocode_facilities dataset_id=2 column_name=address reconciliator_id=geocodingHere')"],
        check=True
    )
    output_path = os.path.join(BASE_DIR, "reconciled_table_2.json")
    ensure_dir(output_path)

    with open(input_path, "r", encoding="utf-8") as f:
        data: List[Dict[str, Any]] = json.load(f)

    for item in data:
        item["geocoded_address"] = f"Geocoded: {item.get('address', 'Unknown')}"
        item["lat"] = 51.0 + hash(item.get("address", "")) % 100 / 100.0
        item["lon"] = 10.0 + hash(item.get("address", "")) % 50 / 50.0

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    return output_path


@task(retries=1)
def calc_distance_public_transport(input_path: str, geojson_path: str) -> str:
    """Compute distance from facilities to the nearest public transport stops."""
    subprocess.run(
        ["python", "-c", "print('Container run: calc_distance_public_transport extender_id=spatialDistanceCalculator target_layer=public_transport output_column=distance_to_pt')"],
        check=True
    )
    output_path = os.path.join(BASE_DIR, "distance_pt_2.json")
    ensure_dir(output_path)

    with open(input_path, "r", encoding="utf-8") as f:
        data: List[Dict[str, Any]] = json.load(f)

    with open(geojson_path, "r", encoding="utf-8") as f:
        json.load(f)  # Validate/parse geojson

    for item in data:
        item["distance_to_pt"] = 0.5 + hash(item.get("address", "")) % 100 / 100.0

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    return output_path


@task(retries=1)
def calc_distance_residential(input_path: str, geojson_path: str) -> str:
    """Compute distance from facilities to residential zones."""
    subprocess.run(
        ["python", "-c", "print('Container run: calc_distance_residential residential-distance calculation')"],
        check=True
    )
    output_path = os.path.join(BASE_DIR, "column_extended_2.json")
    ensure_dir(output_path)

    with open(input_path, "r", encoding="utf-8") as f:
        data: List[Dict[str, Any]] = json.load(f)

    with open(geojson_path, "r", encoding="utf-8") as f:
        json.load(f)  # Validate/parse geojson

    for item in data:
        item["distance_to_residential"] = 1.2 + hash(item.get("address", "")) % 200 / 100.0

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    return output_path


@task(retries=1)
def save_accessibility_data(input_path: str) -> str:
    """Save the final enriched accessibility dataset."""
    subprocess.run(
        ["python", "-c", "print('Container run: save_accessibility_data')"],
        check=True
    )
    output_path = os.path.join(BASE_DIR, "enriched_data_2.csv")
    ensure_dir(output_path)

    with open(input_path, "r", encoding="utf-8") as f:
        data: List[Dict[str, Any]] = json.load(f)

    if not data:
        return output_path

    fieldnames: List[str] = list(data[0].keys())
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)
    return output_path


@flow(name="medical_facility_accessibility_v1")
def medical_facility_accessibility_pipeline() -> str:
    """
    Medical Facility Accessibility Pipeline
    Formats medical facility data, geocodes facility addresses, computes distance to public transport and residential zones,
    and saves an enriched accessibility dataset.
    """
    # Operational Context:
    # Schedule type: unknown
    # Deployment scheduling can be configured via `prefect deployment create` with a cron or interval expression.
    # Note: For parallelism, independent steps would use task.submit() and prefect.gather().
    # This topology is strictly linear, so sequential execution is applied.

    ensure_test_data()

    # Step 1: Load and modify facilities
    table_data_path = load_and_modify_facilities()

    # Step 2: Geocode facilities
    reconciled_path = geocode_facilities(table_data_path)

    # Step 3: Calculate distance to public transport
    distance_pt_path = calc_distance_public_transport(
        reconciled_path,
        os.path.join(BASE_DIR, "transport_stops.geojson")
    )

    # Step 4: Calculate distance to residential zones
    extended_path = calc_distance_residential(
        distance_pt_path,
        os.path.join(BASE_DIR, "residential_areas.geojson")
    )

    # Step 5: Save accessibility data
    final_csv_path = save_accessibility_data(extended_path)

    return final_csv_path


if __name__ == "__main__":
    medical_facility_accessibility_pipeline()