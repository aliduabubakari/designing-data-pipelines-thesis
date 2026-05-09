"""
Environmental Monitoring Network Pipeline - Prefect 2.x Flow

A linear enrichment pipeline that processes station data through geocoding,
weather, land-use, and demographic enrichment, then computes risk scores.
"""

import os
import subprocess
from typing import Optional

from prefect import flow, task, get_run_logger

# Configuration - Data directory for input/output artifacts
DATA_DIR = os.environ.get("ENV_MONITORING_DATA_DIR", "./data")

# Container images (configure via environment variables or use defaults)
# Note: In production, set these environment variables to actual image references
CONTAINER_IMAGES = {
    "load_modify": os.environ.get("LOAD_MODIFY_IMAGE", "environmental/load-modify-stations:latest"),
    "geocode": os.environ.get("GEOCODE_IMAGE", "environmental/geocode-stations:latest"),
    "weather": os.environ.get("WEATHER_IMAGE", "environmental/fetch-weather:latest"),
    "land_use": os.environ.get("LAND_USE_IMAGE", "environmental/classify-land-use:latest"),
    "pop_density": os.environ.get("POP_DENSITY_IMAGE", "environmental/fetch-pop-density:latest"),
    "risk_score": os.environ.get("RISK_SCORE_IMAGE", "environmental/calculate-risk:latest"),
    "save_dataset": os.environ.get("SAVE_DATASET_IMAGE", "environmental/save-dataset:latest"),
}


def _run_container(
    image: str,
    command_args: list[str],
    env_vars: Optional[dict] = None,
    check: bool = True
) -> subprocess.CompletedProcess:
    """
    Execute a Docker container with the specified image and arguments.
    Uses subprocess for safe container execution.
    """
    logger = get_run_logger()
    
    # Build docker run command
    cmd = ["docker", "run", "--rm"]
    
    # Mount data directory
    abs_data_dir = os.path.abspath(DATA_DIR)
    cmd.extend(["-v", f"{abs_data_dir}:/data"])
    
    # Pass through environment variables for API authentication
    if env_vars:
        for key, value in env_vars.items():
            if value:
                cmd.extend(["-e", f"{key}={value}"])
            else:
                # Pass through from host environment
                cmd.extend(["-e", key])
    
    cmd.append(image)
    cmd.extend(command_args)
    
    logger.info(f"Running container: {image}")
    logger.debug(f"Command: {' '.join(cmd)}")
    
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        check=check
    )
    
    if result.stdout:
        logger.debug(f"Container stdout: {result.stdout}")
    if result.stderr:
        logger.debug(f"Container stderr: {result.stderr}")
    
    return result


@task(retries=1)
def load_and_modify_stations(
    input_file: str = "stations.csv",
    output_file: str = "table_data_2.json",
    dataset_id: int = 2,
    date_column: str = "installation_date",
    table_name: str = "JOT_"
) -> str:
    """
    Ingest and format station data from CSV into structured JSON form.
    
    Mechanism: container_run
    Inputs: stations.csv
    Outputs: table_data_2.json
    """
    logger = get_run_logger()
    logger.info(f"Loading and modifying stations from {input_file}")
    
    # Ensure data directory exists
    os.makedirs(DATA_DIR, exist_ok=True)
    
    command_args = [
        "--input", f"/data/{input_file}",
        "--output", f"/data/{output_file}",
        "--dataset-id", str(dataset_id),
        "--date-column", date_column,
        "--table-name", table_name
    ]
    
    _run_container(
        image=CONTAINER_IMAGES["load_modify"],
        command_args=command_args
    )
    
    output_path = os.path.join(DATA_DIR, output_file)
    logger.info(f"Station data saved to {output_path}")
    return output_path


@task(retries=1)
def geocode_stations(
    input_file: str = "table_data_2.json",
    output_file: str = "reconciled_table_2.json",
    column_name: str = "location",
    reconciliator_id: str = "geocodingHere",
    dataset_id: int = 2
) -> str:
    """
    Geocode station locations using the HERE Geocoding API.
    
    Mechanism: container_run
    Inputs: table_data_2.json
    Outputs: reconciled_table_2.json
    Integration: HERE Geocoding API
    """
    logger = get_run_logger()
    logger.info(f"Geocoding stations from {input_file}")
    
    command_args = [
        "--input", f"/data/{input_file}",
        "--output", f"/data/{output_file}",
        "--column-name", column_name,
        "--reconciliator-id", reconciliator_id,
        "--dataset-id", str(dataset_id)
    ]
    
    # Pass HERE API credentials from environment
    env_vars = {
        "HERE_API_KEY": os.environ.get("HERE_API_KEY", ""),
        "HERE_APP_ID": os.environ.get("HERE_APP_ID", "")
    }
    
    _run_container(
        image=CONTAINER_IMAGES["geocode"],
        command_args=command_args,
        env_vars=env_vars
    )
    
    output_path = os.path.join(DATA_DIR, output_file)
    logger.info(f"Geocoded stations saved to {output_path}")
    return output_path


@task(retries=1)
def fetch_historical_weather(
    input_file: str = "reconciled_table_2.json",
    output_file: str = "open_meteo_2.json",
    latitude_column: str = "latitude",
    longitude_column: str = "longitude"
) -> str:
    """
    Fetch historical weather data for station locations using OpenMeteo API.
    
    Mechanism: container_run
    Inputs: reconciled_table_2.json
    Outputs: open_meteo_2.json
    Integration: OpenMeteo API
    """
    logger = get_run_logger()
    logger.info(f"Fetching historical weather for stations in {input_file}")
    
    command_args = [
        "--input", f"/data/{input_file}",
        "--output", f"/data/{output_file}",
        "--latitude-column", latitude_column,
        "--longitude-column", longitude_column
    ]
    
    # OpenMeteo is typically free/open, but pass API key if configured
    env_vars = {
        "OPEN_METEO_API_KEY": os.environ.get("OPEN_METEO_API_KEY", "")
    }
    
    _run_container(
        image=CONTAINER_IMAGES["weather"],
        command_args=command_args,
        env_vars=env_vars
    )
    
    output_path = os.path.join(DATA_DIR, output_file)
    logger.info(f"Weather-enriched data saved to {output_path}")
    return output_path


@task(retries=1)
def classify_land_use(
    input_file: str = "open_meteo_2.json",
    output_file: str = "land_use_2.json",
    spatial_lookup_radius: int = 1000
) -> str:
    """
    Classify surrounding land use for each station using Geoapify API.
    
    Mechanism: container_run
    Inputs: open_meteo_2.json
    Outputs: land_use_2.json
    Integration: Geoapify API
    """
    logger = get_run_logger()
    logger.info(f"Classifying land use for stations in {input_file}")
    
    command_args = [
        "--input", f"/data/{input_file}",
        "--output", f"/data/{output_file}",
        "--spatial-lookup-radius", str(spatial_lookup_radius)
    ]
    
    env_vars = {
        "GEOAPIFY_API_KEY": os.environ.get("GEOAPIFY_API_KEY", "")
    }
    
    _run_container(
        image=CONTAINER_IMAGES["land_use"],
        command_args=command_args,
        env_vars=env_vars
    )
    
    output_path = os.path.join(DATA_DIR, output_file)
    logger.info(f"Land-use classified data saved to {output_path}")
    return output_path


@task(retries=1)
def fetch_population_density(
    input_file: str = "land_use_2.json",
    output_file: str = "pop_density_2.json"
) -> str:
    """
    Add population-density context for each station using WorldPop API.
    
    Mechanism: container_run
    Inputs: land_use_2.json
    Outputs: pop_density_2.json
    Integration: WorldPop API
    """
    logger = get_run_logger()
    logger.info(f"Fetching population density for stations in {input_file}")
    
    command_args = [
        "--input", f"/data/{input_file}",
        "--output", f"/data/{output_file}"
    ]
    
    env_vars = {
        "WORLDPOP_API_KEY": os.environ.get("WORLDPOP_API_KEY", "")
    }
    
    _run_container(
        image=CONTAINER_IMAGES["pop_density"],
        command_args=command_args,
        env_vars=env_vars
    )
    
    output_path = os.path.join(DATA_DIR, output_file)
    logger.info(f"Population-density enriched data saved to {output_path}")
    return output_path


@task(retries=1)
def calculate_risk_score(
    input_file: str = "pop_density_2.json",
    output_file: str = "column_extended_2.json",
    risk_weight_weather: float = 0.3,
    risk_weight_land_use: float = 0.3,
    risk_weight_population: float = 0.4
) -> str:
    """
    Compute composite environmental risk score.
    
    Mechanism: container_run
    Inputs: pop_density_2.json
    Outputs: column_extended_2.json
    
    Note: Scoring formula uses configurable weights for weather, land-use,
    and population density factors.
    """
    logger = get_run_logger()
    logger.info(f"Calculating risk scores for stations in {input_file}")
    
    command_args = [
        "--input", f"/data/{input_file}",
        "--output", f"/data/{output_file}",
        "--risk-weight-weather", str(risk_weight_weather),
        "--risk-weight-land-use", str(risk_weight_land_use),
        "--risk-weight-population", str(risk_weight_population)
    ]
    
    _run_container(
        image=CONTAINER_IMAGES["risk_score"],
        command_args=command_args
    )
    
    output_path = os.path.join(DATA_DIR, output_file)
    logger.info(f"Risk-scored data saved to {output_path}")
    return output_path


@task(retries=1)
def save_environmental_dataset(
    input_file: str = "column_extended_2.json",
    output_file: str = "enriched_data_2.csv"
) -> str:
    """
    Materialize the final enriched environmental dataset.
    
    Mechanism: container_run
    Inputs: column_extended_2.json
    Outputs: enriched_data_2.csv
    """
    logger = get_run_logger()
    logger.info(f"Saving final environmental dataset from {input_file}")
    
    command_args = [
        "--input", f"/data/{input_file}",
        "--output", f"/data/{output_file}"
    ]
    
    _run_container(
        image=CONTAINER_IMAGES["save_dataset"],
        command_args=command_args
    )
    
    output_path = os.path.join(DATA_DIR, output_file)
    logger.info(f"Final enriched dataset saved to {output_path}")
    return output_path


@flow(
    name="environmental_monitoring_network_v1",
    description="Enrich station data with geocoding, weather, land-use, and demographic context, then compute environmental risk scores."
)
def environmental_monitoring_pipeline(
    input_file: str = "stations.csv",
    dataset_id: int = 2,
    date_column: str = "installation_date",
    table_name: str = "JOT_"
) -> str:
    """
    Environmental Monitoring Network Pipeline.
    
    Linear enrichment pipeline processing station data through:
    1. Load and format station data
    2. Geocode station locations
    3. Fetch historical weather data
    4. Classify land use
    5. Fetch population density
    6. Calculate risk scores
    7. Save final dataset
    
    Returns:
        Path to the final enriched dataset CSV file.
    """
    logger = get_run_logger()
    logger.info("Starting Environmental Monitoring Network Pipeline")
    
    # Step 1: Load and modify stations
    table_data_path = load_and_modify_stations(
        input_file=input_file,
        output_file="table_data_2.json",
        dataset_id=dataset_id,
        date_column=date_column,
        table_name=table_name
    )
    
    # Step 2: Geocode stations
    geocoded_path = geocode_stations(
        input_file="table_data_2.json",
        output_file="reconciled_table_2.json",
        column_name="location",
        reconciliator_id="geocodingHere",
        dataset_id=dataset_id
    )
    
    # Step 3: Fetch historical weather
    weather_path = fetch_historical_weather(
        input_file="reconciled_table_2.json",
        output_file="open_meteo_2.json"
    )
    
    # Step 4: Classify land use
    land_use_path = classify_land_use(
        input_file="open_meteo_2.json",
        output_file="land_use_2.json"
    )
    
    # Step 5: Fetch population density
    pop_density_path = fetch_population_density(
        input_file="land_use_2.json",
        output_file="pop_density_2.json"
    )
    
    # Step 6: Calculate risk score
    risk_score_path = calculate_risk_score(
        input_file="pop_density_2.json",
        output_file="column_extended_2.json"
    )
    
    # Step 7: Save final dataset
    final_path = save_environmental_dataset(
        input_file="column_extended_2.json",
        output_file="enriched_data_2.csv"
    )
    
    logger.info(f"Pipeline completed successfully. Final dataset: {final_path}")
    return final_path


# Deployment scheduling note:
# Schedule type is unspecified in the pipeline definition.
# To deploy with a schedule, use:
#   prefect deployment build environmental_monitoring_pipeline:environmental_monitoring_pipeline \
#       --name "environmental-monitoring-daily" \
#       --cron "0 6 * * *" \
#       --apply
# Or configure via Prefect UI with desired schedule expression.

if __name__ == "__main__":
    # Local execution entry point
    # Ensure Docker is available and container images are pulled/built
    # Set environment variables for API keys before running:
    #   export HERE_API_KEY=your_key
    #   export GEOAPIFY_API_KEY=your_key
    #   export WORLDPOP_API_KEY=your_key
    
    result = environmental_monitoring_pipeline()
    print(f"Pipeline completed. Output: {result}")