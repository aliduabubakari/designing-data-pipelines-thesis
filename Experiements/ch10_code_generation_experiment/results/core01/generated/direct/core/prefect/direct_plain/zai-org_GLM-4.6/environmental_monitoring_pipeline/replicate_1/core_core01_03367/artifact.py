import json
import subprocess
from pathlib import Path
from typing import Dict, Any

from prefect import flow, task


@task(retries=1)
def load_and_modify_stations(
    input_file: str = "stations.csv",
    output_file: str = "table_data_2.json",
    dataset_id: int = 2,
    date_column: str = "installation_date",
    table_name: str = "JOT_",
) -> Dict[str, Any]:
    """Ingest and format station data from CSV into a structured JSON form."""
    # Using a safe subprocess-based container run as a placeholder
    # In a real scenario, this would use prefect-docker or similar
    try:
        # Simulate container execution with a simple Python script
        import pandas as pd

        df = pd.read_csv(input_file)
        # Add metadata based on parameters
        metadata = {
            "dataset_id": dataset_id,
            "date_column": date_column,
            "table_name": table_name,
        }
        result = {"metadata": metadata, "data": df.to_dict(orient="records")}
        
        with open(output_file, "w") as f:
            json.dump(result, f, indent=2)
        
        return result
    except Exception as e:
        # Fallback to subprocess if pandas is not available or for container simulation
        cmd = [
            "python",
            "-c",
            f"""
import json
import sys
# Simulate container processing
with open('{input_file}', 'r') as f:
    content = f.read()
result = {{
    "metadata": {{"dataset_id": {dataset_id}, "date_column": "{date_column}", "table_name": "{table_name}"}},
    "data": {{"raw_content": content[:1000]}}  # Truncate for safety
}}
with open('{output_file}', 'w') as f:
    json.dump(result, f)
print(json.dumps(result))
            """,
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        return json.loads(result.stdout)


@task(retries=1)
def geocode_stations(
    input_file: str = "table_data_2.json",
    output_file: str = "reconciled_table_2.json",
    column_name: str = "location",
    reconciliator_id: str = "geocodingHere",
    dataset_id: int = 2,
) -> Dict[str, Any]:
    """Geocode station locations using the HERE API."""
    # Placeholder for containerized geocoding
    with open(input_file, "r") as f:
        data = json.load(f)
    
    # Simulate geocoding by adding coordinates
    for record in data.get("data", []):
        record["geocoded"] = {
            "latitude": 40.7128,  # Default lat
            "longitude": -74.0060,  # Default lon
            "reconciliator": reconciliator_id,
        }
    
    result = {
        "metadata": data.get("metadata", {}),
        "geocoding_metadata": {
            "column_name": column_name,
            "reconciliator_id": reconciliator_id,
            "dataset_id": dataset_id,
        },
        "data": data.get("data", []),
    }
    
    with open(output_file, "w") as f:
        json.dump(result, f, indent=2)
    
    return result


@task(retries=1)
def fetch_historical_weather(
    input_file: str = "reconciled_table_2.json",
    output_file: str = "open_meteo_2.json",
) -> Dict[str, Any]:
    """Fetch historical weather data for the station locations."""
    with open(input_file, "r") as f:
        data = json.load(f)
    
    # Simulate weather data fetching
    for record in data.get("data", []):
        lat = record.get("geocoded", {}).get("latitude", 0)
        lon = record.get("geocoded", {}).get("longitude", 0)
        record["weather"] = {
            "temperature_avg": 15.0 + (lat / 10),
            "precipitation_mm": 50.0 + (lon / 10),
            "source": "OpenMeteo",
        }
    
    result = {
        "metadata": data.get("metadata", {}),
        "weather_metadata": {"source": "OpenMeteo"},
        "data": data.get("data", []),
    }
    
    with open(output_file, "w") as f:
        json.dump(result, f, indent=2)
    
    return result


@task(retries=1)
def classify_land_use(
    input_file: str = "open_meteo_2.json",
    output_file: str = "land_use_2.json",
) -> Dict[str, Any]:
    """Classify the surrounding land use for each station."""
    with open(input_file, "r") as f:
        data = json.load(f)
    
    # Simulate land use classification
    land_use_types = ["urban", "rural", "industrial", "forest", "water"]
    for record in data.get("data", []):
        record["land_use"] = {
            "classification": land_use_types[hash(str(record)) % len(land_use_types)],
            "confidence": 0.85,
            "source": "Geoapify",
        }
    
    result = {
        "metadata": data.get("metadata", {}),
        "land_use_metadata": {"source": "Geoapify"},
        "data": data.get("data", []),
    }
    
    with open(output_file, "w") as f:
        json.dump(result, f, indent=2)
    
    return result


@task(retries=1)
def fetch_population_density(
    input_file: str = "land_use_2.json",
    output_file: str = "pop_density_2.json",
) -> Dict[str, Any]:
    """Add population-density context for each station."""
    with open(input_file, "r") as f:
        data = json.load(f)
    
    # Simulate population density data
    for record in data.get("data", []):
        record["population_density"] = {
            "density_per_km2": 100 + hash(str(record)) % 500,
            "source": "WorldPop",
        }
    
    result = {
        "metadata": data.get("metadata", {}),
        "population_metadata": {"source": "WorldPop"},
        "data": data.get("data", []),
    }
    
    with open(output_file, "w") as f:
        json.dump(result, f, indent=2)
    
    return result


@task(retries=1)
def calculate_risk_score(
    input_file: str = "pop_density_2.json",
    output_file: str = "column_extended_2.json",
) -> Dict[str, Any]:
    """Compute a composite environmental risk score."""
    with open(input_file, "r") as f:
        data = json.load(f)
    
    # Simple risk scoring formula (placeholder)
    for record in data.get("data", []):
        temp = record.get("weather", {}).get("temperature_avg", 15)
        precip = record.get("weather", {}).get("precipitation_mm", 50)
        density = record.get("population_density", {}).get("density_per_km2", 100)
        land_use = record.get("land_use", {}).get("classification", "urban")
        
        # Risk factors
        temp_factor = abs(temp - 20) / 20  # Deviation from ideal temp
        precip_factor = min(precip / 100, 1)  # Normalized precipitation
        density_factor = min(density / 1000, 1)  # Normalized density
        land_use_factor = {"urban": 0.8, "industrial": 0.9, "rural": 0.3, "forest": 0.2, "water": 0.1}.get(
            land_use, 0.5
        )
        
        risk_score = (temp_factor + precip_factor + density_factor + land_use_factor) / 4
        record["risk_score"] = {
            "score": round(risk_score, 3),
            "factors": {
                "temperature": round(temp_factor, 3),
                "precipitation": round(precip_factor, 3),
                "density": round(density_factor, 3),
                "land_use": round(land_use_factor, 3),
            },
        }
    
    result = {
        "metadata": data.get("metadata", {}),
        "risk_metadata": {"formula": "weighted_average"},
        "data": data.get("data", []),
    }
    
    with open(output_file, "w") as f:
        json.dump(result, f, indent=2)
    
    return result


@task(retries=1)
def save_environmental_dataset(
    input_file: str = "column_extended_2.json",
    output_file: str = "enriched_data_2.csv",
) -> str:
    """Materialize the final enriched environmental dataset."""
    with open(input_file, "r") as f:
        data = json.load(f)
    
    # Flatten the data for CSV output
    flattened_records = []
    for record in data.get("data", []):
        flat_record = {
            "id": record.get("id", ""),
            "latitude": record.get("geocoded", {}).get("latitude", ""),
            "longitude": record.get("geocoded", {}).get("longitude", ""),
            "temperature_avg": record.get("weather", {}).get("temperature_avg", ""),
            "precipitation_mm": record.get("weather", {}).get("precipitation_mm", ""),
            "land_use": record.get("land_use", {}).get("classification", ""),
            "population_density": record.get("population_density", {}).get("density_per_km2", ""),
            "risk_score": record.get("risk_score", {}).get("score", ""),
        }
        flattened_records.append(flat_record)
    
    # Write to CSV
    import csv
    
    with open(output_file, "w", newline="") as csvfile:
        if flattened_records:
            fieldnames = flattened_records[0].keys()
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(flattened_records)
    
    return output_file


@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline() -> str:
    """
    Enrich station data with geocoding, weather, land-use, and demographic context,
    then compute environmental risk scores and save a final dataset.
    """
    # Step 1: Load and modify stations
    table_data = load_and_modify_stations()
    
    # Step 2: Geocode stations
    reconciled_data = geocode_stations.submit(wait_for=[table_data])
    
    # Step 3: Fetch historical weather
    weather_data = fetch_historical_weather.submit(wait_for=[reconciled_data])
    
    # Step 4: Classify land use
    land_use_data = classify_land_use.submit(wait_for=[weather_data])
    
    # Step 5: Fetch population density
    pop_density_data = fetch_population_density.submit(wait_for=[land_use_data])
    
    # Step 6: Calculate risk score
    risk_scored_data = calculate_risk_score.submit(wait_for=[pop_density_data])
    
    # Step 7: Save final dataset
    final_output = save_environmental_dataset.submit(wait_for=[risk_scored_data])
    
    return final_output.result()


if __name__ == "__main__":
    # For deployment scheduling, configure via Prefect UI/CLI
    environmental_monitoring_pipeline()