from prefect import flow, task
import subprocess
import os
from typing import Dict, List

@task(retries=1)
def run_container(image: str, command: List[str], env_vars: Dict[str, str] = None) -> str:
    """Run a container using Docker with environment variables and current directory mounted."""
    docker_cmd = ["docker", "run", "--rm"]
    
    # Mount current working directory
    current_dir = os.getcwd()
    docker_cmd.extend(["-v", f"{current_dir}:{current_dir}"])
    
    # Set working directory to current directory
    docker_cmd.extend(["-w", current_dir])
    
    # Add environment variables
    if env_vars:
        for key, value in env_vars.items():
            docker_cmd.extend(["-e", f"{key}={value}"])
    
    docker_cmd.append(image)
    docker_cmd.extend(command)
    
    result = subprocess.run(docker_cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Container failed: {result.stderr}")
    return result.stdout

@task(retries=1)
def load_and_modify_stations(image: str, command: List[str]) -> None:
    """Step 1: Ingest and format station data from CSV into structured JSON."""
    env_vars = {
        "INPUT_FILE": "stations.csv",
        "OUTPUT_FILE": "table_data_2.json",
        "DATASET_ID": "2",
        "DATE_COLUMN": "installation_date",
        "TABLE_NAME": "JOT_"
    }
    run_container(image, command, env_vars)

@task(retries=1)
def geocode_stations(image: str, command: List[str]) -> None:
    """Step 2: Geocode station locations using HERE API."""
    env_vars = {
        "INPUT_FILE": "table_data_2.json",
        "OUTPUT_FILE": "reconciled_table_2.json",
        "COLUMN_NAME": "location",
        "RECONCILIATOR_ID": "geocodingHere",
        "DATASET_ID": "2"
    }
    run_container(image, command, env_vars)

@task(retries=1)
def fetch_historical_weather(image: str, command: List[str]) -> None:
    """Step 3: Fetch historical weather data for station locations."""
    env_vars = {
        "INPUT_FILE": "reconciled_table_2.json",
        "OUTPUT_FILE": "open_meteo_2.json"
    }
    run_container(image, command, env_vars)

@task(retries=1)
def classify_land_use(image: str, command: List[str]) -> None:
    """Step 4: Classify surrounding land use for each station."""
    env_vars = {
        "INPUT_FILE": "open_meteo_2.json",
        "OUTPUT_FILE": "land_use_2.json"
    }
    run_container(image, command, env_vars)

@task(retries=1)
def fetch_population_density(image: str, command: List[str]) -> None:
    """Step 5: Add population-density context for each station."""
    env_vars = {
        "INPUT_FILE": "land_use_2.json",
        "OUTPUT_FILE": "pop_density_2.json"
    }
    run_container(image, command, env_vars)

@task(retries=1)
def calculate_risk_score(image: str, command: List[str]) -> None:
    """Step 6: Compute composite environmental risk score."""
    env_vars = {
        "INPUT_FILE": "pop_density_2.json",
        "OUTPUT_FILE": "column_extended_2.json"
    }
    run_container(image, command, env_vars)

@task(retries=1)
def save_environmental_dataset(image: str, command: List[str]) -> None:
    """Step 7: Materialize final enriched environmental dataset."""
    env_vars = {
        "INPUT_FILE": "column_extended_2.json",
        "OUTPUT_FILE": "enriched_data_2.csv"
    }
    run_container(image, command, env_vars)

@flow
def environmental_monitoring_network(
    step_images: Dict[str, str],
    step_commands: Dict[str, List[str]]
) -> None:
    """
    Environmental monitoring enrichment pipeline.
    
    Args:
        step_images: Dict mapping step names to container images
        step_commands: Dict mapping step names to command lists
    """
    t1 = load_and_modify_stations(
        step_images["load_and_modify_stations"],
        step_commands["load_and_modify_stations"]
    )
    t2 = geocode_stations(
        step_images["geocode_stations"],
        step_commands["geocode_stations"]
    )
    t3 = fetch_historical_weather(
        step_images["fetch_historical_weather"],
        step_commands["fetch_historical_weather"]
    )
    t4 = classify_land_use(
        step_images["classify_land_use"],
        step_commands["classify_land_use"]
    )
    t5 = fetch_population_density(
        step_images["fetch_population_density"],
        step_commands["fetch_population_density"]
    )
    t6 = calculate_risk_score(
        step_images["calculate_risk_score"],
        step_commands["calculate_risk_score"]
    )
    t7 = save_environmental_dataset(
        step_images["save_environmental_dataset"],
        step_commands["save_environmental_dataset"]
    )

if __name__ == "__main__":
    # Example configuration - replace with actual images and commands
    step_images = {
        "load_and_modify_stations": "your-load-image:latest",
        "geocode_stations": "your-geocode-image:latest",
        "fetch_historical_weather": "your-weather-image:latest",
        "classify_land_use": "your-landuse-image:latest",
        "fetch_population_density": "your-population-image:latest",
        "calculate_risk_score": "your-risk-image:latest",
        "save_environmental_dataset": "your-save-image:latest"
    }
    step_commands = {
        "load_and_modify_stations": ["python", "process_stations.py"],
        "geocode_stations": ["python", "geocode.py"],
        "fetch_historical_weather": ["python", "fetch_weather.py"],
        "classify_land_use": ["python", "classify_landuse.py"],
        "fetch_population_density": ["python", "fetch_population.py"],
        "calculate_risk_score": ["python", "calculate_risk.py"],
        "save_environmental_dataset": ["python", "save_dataset.py"]
    }
    environmental_monitoring_network(step_images, step_commands)