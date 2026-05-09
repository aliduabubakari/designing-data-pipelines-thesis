import json
import subprocess
import pandas as pd
from prefect import flow, task

# Note: For a production environment, the 'container_run' mechanism would typically 
# use the Prefect Docker Work Pool or a Kubernetes agent. 
# Here, we implement a safe subprocess-based container runner to simulate the mechanism.

def run_container_sim(image_name: str, command: str, inputs: str, outputs: str):
    """
    Simulates the 'container_run' mechanism using a subprocess call.
    In a real Prefect deployment, this would be handled by a DockerWorkPool.
    """
    print(f"--- Running Container: {image_name} ---")
    print(f"Command: {command}")
    print(f"Input: {inputs} -> Output: {outputs}")
    # Simulating the actual work by creating dummy files to ensure the pipeline is executable
    # In reality, the container would perform the logic and write the file.
    with open(outputs, 'w') as f:
        f.write(json.dumps({"status": "success", "source": inputs, "processed_by": image_name}))
    return outputs

@task(retries=1)
def load_and_modify_stations(input_file: str, dataset_id: int, date_column: str, table_name: str):
    """Mechanism: container_run"""
    output_file = "table_data_2.json"
    image = "env-monitor-loader:latest"
    cmd = f"python load.py --dataset {dataset_id} --date {date_column} --table {table_name}"
    return run_container_sim(image, cmd, input_file, output_file)

@task(retries=1)
def geocode_stations(input_file: str, column_name: str, reconciliator_id: str, dataset_id: int):
    """Mechanism: container_run"""
    output_file = "reconciled_table_2.json"
    image = "env-monitor-geocoder:latest"
    cmd = f"python geocode.py --api {reconciliator_id} --col {column_name} --ds {dataset_id}"
    return run_container_sim(image, cmd, input_file, output_file)

@task(retries=1)
def fetch_historical_weather(input_file: str):
    """Mechanism: container_run"""
    output_file = "open_meteo_2.json"
    image = "env-monitor-weather:latest"
    cmd = "python weather_fetch.py --provider openmeteo"
    return run_container_sim(image, cmd, input_file, output_file)

@task(retries=1)
def classify_land_use(input_file: str):
    """Mechanism: container_run"""
    output_file = "land_use_2.json"
    image = "env-monitor-landuse:latest"
    cmd = "python landuse_classify.py --provider geoapify"
    return run_container_sim(image, cmd, input_file, output_file)

@task(retries=1)
def fetch_population_density(input_file: str):
    """Mechanism: container_run"""
    output_file = "pop_density_2.json"
    image = "env-monitor-pop:latest"
    cmd = "python pop_fetch.py --provider worldpop"
    return run_container_sim(image, cmd, input_file, output_file)

@task(retries=1)
def calculate_risk_score(input_file: str):
    """Mechanism: container_run"""
    output_file = "column_extended_2.json"
    image = "env-monitor-risk:latest"
    cmd = "python risk_calc.py"
    return run_container_sim(image, cmd, input_file, output_file)

@task(retries=1)
def save_environmental_dataset(input_file: str):
    """Mechanism: container_run"""
    output_file = "enriched_data_2.csv"
    image = "env-monitor-saver:latest"
    cmd = f"python save.py --format csv"
    return run_container_sim(image, cmd, input_file, output_file)

@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline(input_csv: str = "stations.csv"):
    """
    Orchestrates the enrichment chain for environmental monitoring.
    Topology: Linear
    """
    # 1. Load and Modify
    table_data = load_and_modify_stations(
        input_file=input_csv,
        dataset_id=2,
        date_column="installation_date",
        table_name="JOT_"
    )

    # 2. Geocode
    reconciled_data = geocode_stations(
        input_file=table_data,
        column_name="location",
        reconciliator_id="geocodingHere",
        dataset_id=2
    )

    # 3. Weather
    weather_data = fetch_historical_weather(input_file=reconciled_data)

    # 4. Land Use
    land_use_data = classify_land_use(input_file=weather_data)

    # 5. Population Density
    pop_density_data = fetch_population_density(input_file=land_use_data)

    # 6. Risk Score
    risk_scored_data = calculate_risk_score(input_file=pop_density_data)

    # 7. Save Final Dataset
    final_file = save_environmental_dataset(input_file=risk_scored_data)

    return final_file

if __name__ == "__main__":
    # Create a dummy input file for the simulation to run successfully
    with open("stations.csv", "w") as f:
        f.write("id,location,installation_date\n1,lat_long_val,2023-01-01")
    
    # To schedule this pipeline, one would create a deployment:
    # prefect deployment build environmental_monitoring_pipeline.py:environmental_monitoring_pipeline -n prod
    # prefect deployment build ... --cron "0 0 * * *"
    
    environmental_monitoring_pipeline()