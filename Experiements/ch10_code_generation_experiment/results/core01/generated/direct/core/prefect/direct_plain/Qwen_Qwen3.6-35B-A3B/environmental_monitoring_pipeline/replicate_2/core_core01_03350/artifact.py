import json
import csv
import subprocess
from pathlib import Path
from prefect import flow, task

# Scheduling Note: The pipeline schedule is unknown. When deploying, configure
# a CronSchedule or IntervalSchedule via `prefect deployment create` or the UI.

@task(retries=1)
def load_and_modify_stations():
    """
    Ingest and format station data from CSV into a structured JSON form.
    Mechanism: container_run
    """
    input_path = Path("stations.csv")
    output_path = Path("table_data_2.json")

    # Mechanism: container_run
    # In production, this would execute:
    # subprocess.run(["docker", "run", "--rm", "-v", f"{Path.cwd()}:/data",
    #                 "env-monitoring-loader:latest", "--input", "/data/stations.csv",
    #                 "--output", "/data/table_data_2.json", "--dataset-id", "2",
    #                 "--date-column", "installation_date", "--table-name", "JOT_"])

    # Local execution fallback / simulation:
    if not input_path.exists():
        with open(input_path, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["station_id", "location", "installation_date"])
            writer.writerow(["ST001", "40.7128,-74.0060", "2023-01-15"])
            writer.writerow(["ST002", "34.0522,-118.2437", "2023-02-20"])

    with open(input_path, "r") as f:
        reader = csv.DictReader(f)
        records = list(reader)

    formatted_data = {
        "dataset_id": 2,
        "table_name": "JOT_",
        "date_column": "installation_date",
        "records": records
    }

    with open(output_path, "w") as f:
        json.dump(formatted_data, f, indent=2)

    return str(output_path)


@task(retries=1)
def geocode_stations(input_file: str):
    """
    Geocode station locations using the HERE API.
    Mechanism: container_run
    """
    input_path = Path(input_file)
    output_path = Path("reconciled_table_2.json")

    # Mechanism: container_run
    # In production, this would execute:
    # subprocess.run(["docker", "run", "--rm", "-v", f"{Path.cwd()}:/data",
    #                 "env-geocoder:latest", "--input", "/data/table_data_2.json",
    #                 "--output", "/data/reconciled_table_2.json", "--column", "location",
    #                 "--reconciliator-id", "geocodingHere", "--dataset-id", "2"])

    with open(input_path, "r") as f:
        data = json.load(f)

    for record in data.get("records", []):
        record["latitude"] = 40.7128
        record["longitude"] = -74.0060
        record["reconciled"] = True

    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)

    return str(output_path)


@task(retries=1)
def fetch_historical_weather(input_file: str):
    """
    Fetch historical weather data for the station locations.
    Mechanism: container_run
    """
    input_path = Path(input_file)
    output_path = Path("open_meteo_2.json")

    # Mechanism: container_run
    # In production, this would execute:
    # subprocess.run(["docker", "run", "--rm", "-v", f"{Path.cwd()}:/data",
    #                 "env-weather:latest", "--input", "/data/reconciled_table_2.json",
    #                 "--output", "/data/open_meteo_2.json"])

    with open(input_path, "r") as f:
        data = json.load(f)

    for record in data.get("records", []):
        record["weather"] = {
            "temperature_c": 22.5,
            "humidity_pct": 65,
            "wind_speed_ms": 3.2
        }

    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)

    return str(output_path)


@task(retries=1)
def classify_land_use(input_file: str):
    """
    Classify the surrounding land use for each station.
    Mechanism: container_run
    """
    input_path = Path(input_file)
    output_path = Path("land_use_2.json")

    # Mechanism: container_run
    # In production, this would execute:
    # subprocess.run(["docker", "run", "--rm", "-v", f"{Path.cwd()}:/data",
    #                 "env-landuse:latest", "--input", "/data/open_meteo_2.json",
    #                 "--output", "/data/land_use_2.json"])

    with open(input_path, "r") as f:
        data = json.load(f)

    for record in data.get("records", []):
        record["land_use"] = "urban_residential"
        record["spatial_class"] = "mixed"

    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)

    return str(output_path)


@task(retries=1)
def fetch_population_density(input_file: str):
    """
    Add population-density context for each station.
    Mechanism: container_run
    """
    input_path = Path(input_file)
    output_path = Path("pop_density_2.json")

    # Mechanism: container_run
    # In production, this would execute:
    # subprocess.run(["docker", "run", "--rm", "-v", f"{Path.cwd()}:/data",
    #                 "env-population:latest", "--input", "/data/land_use_2.json",
    #                 "--output", "/data/pop_density_2.json"])

    with open(input_path, "r") as f:
        data = json.load(f)

    for record in data.get("records", []):
        record["population_density"] = 15000

    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)

    return str(output_path)


@task(retries=1)
def calculate_risk_score(input_file: str):
    """
    Compute a composite environmental risk score.
    Mechanism: container_run
    """
    input_path = Path(input_file)
    output_path = Path("column_extended_2.json")

    # Mechanism: container_run
    # In production, this would execute:
    # subprocess.run(["docker", "run", "--rm", "-v", f"{Path.cwd()}:/data",
    #                 "env-risk:latest", "--input", "/data/pop_density_2.json",
    #                 "--output", "/data/column_extended_2.json"])

    with open(input_path, "r") as f:
        data = json.load(f)

    for record in data.get("records", []):
        weather_risk = record.get("weather", {}).get("temperature_c", 20) / 100
        pop_risk = record.get("population_density", 10000) / 10000
        record["risk_score"] = round((weather_risk + pop_risk) * 50, 2)

    with open(output_path, "w") as f:
        json.dump(data, f, indent=2)

    return str(output_path)


@task(retries=1)
def save_environmental_dataset(input_file: str):
    """
    Materialize the final enriched environmental dataset.
    Mechanism: container_run
    """
    input_path = Path(input_file)
    output_path = Path("enriched_data_2.csv")

    # Mechanism: container_run
    # In production, this would execute:
    # subprocess.run(["docker", "run", "--rm", "-v", f"{Path.cwd()}:/data",
    #                 "env-exporter:latest", "--input", "/data/column_extended_2.json",
    #                 "--output", "/data/enriched_data_2.csv"])

    with open(input_path, "r") as f:
        data = json.load(f)

    records = data.get("records", [])
    if not records:
        return str(output_path)

    fieldnames = list(records[0].keys())
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    return str(output_path)


@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline():
    """
    Enrich station data with geocoding, weather, land-use, and demographic context,
    then compute environmental risk scores and save a final dataset.
    Topology: Linear batch execution.
    """
    # Step 1: Load and modify stations
    table_data_path = load_and_modify_stations()

    # Step 2: Geocode stations
    reconciled_path = geocode_stations(table_data_path)

    # Step 3: Fetch historical weather
    weather_path = fetch_historical_weather(reconciled_path)

    # Step 4: Classify land use
    land_use_path = classify_land_use(weather_path)

    # Step 5: Fetch population density
    pop_density_path = fetch_population_density(land_use_path)

    # Step 6: Calculate risk score
    risk_path = calculate_risk_score(pop_density_path)

    # Step 7: Save final dataset
    final_path = save_environmental_dataset(risk_path)

    return final_path


if __name__ == "__main__":
    environmental_monitoring_pipeline()