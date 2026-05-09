from prefect import flow, task
import subprocess
import os
from pathlib import Path
from typing import Optional

# Default configuration for container images
# In production, these would be configured via environment variables or deployment settings
DEFAULT_WORKDIR = "/tmp/environmental_monitoring"
DEFAULT_REGISTRY = os.getenv("CONTAINER_REGISTRY", "environmental-monitoring")

CONTAINER_IMAGES = {
    "load_and_modify_stations": f"{DEFAULT_REGISTRY}/load-stations:latest",
    "geocode_stations": f"{DEFAULT_REGISTRY}/geocode-stations:latest",
    "fetch_historical_weather": f"{DEFAULT_REGISTRY}/fetch-weather:latest",
    "classify_land_use": f"{DEFAULT_REGISTRY}/classify-landuse:latest",
    "fetch_population_density": f"{DEFAULT_REGISTRY}/fetch-popdensity:latest",
    "calculate_risk_score": f"{DEFAULT_REGISTRY}/calculate-risk:latest",
    "save_environmental_dataset": f"{DEFAULT_REGISTRY}/save-dataset:latest",
}


def run_docker_container(
    image: str,
    input_file: str,
    output_file: str,
    params: Optional[dict] = None,
    workdir: str = DEFAULT_WORKDIR,
) -> str:
    """
    Execute a Docker container with mounted volume for file I/O.
    Uses subprocess for safe container execution.
    """
    Path(workdir).mkdir(parents=True, exist_ok=True)

    cmd = [
        "docker", "run", "--rm",
        "-v", f"{workdir}:/data",
        "-e", f"INPUT_FILE=/data/{input_file}",
        "-e", f"OUTPUT_FILE=/data/{output_file}",
    ]

    if params:
        for key, value in params.items():
            cmd.extend(["-e", f"{key}={value}"])

    cmd.append(image)

    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode != 0:
        raise RuntimeError(
            f"Container execution failed for image {image}.\n"
            f"Return code: {result.returncode}\n"
            f"Stderr: {result.stderr}"
        )

    output_path = Path(workdir) / output_file
    if not output_path.exists():
        raise FileNotFoundError(
            f"Expected output file not found: {output_path}"
        )

    return str(output_path)


@task(retries=1)
def load_and_modify_stations(
    input_file: str = "stations.csv",
    output_file: str = "table_data_2.json",
    dataset_id: int = 2,
    date_column: str = "installation_date",
    table_name: str = "JOT_",
    workdir: str = DEFAULT_WORKDIR,
) -> str:
    """
    Ingest and format station data from CSV into a structured JSON form.
    """
    params = {
        "DATASET_ID": str(dataset_id),
        "DATE_COLUMN": date_column,
        "TABLE_NAME": table_name,
    }

    output_path = run_docker_container(
        image=CONTAINER_IMAGES["load_and_modify_stations"],
        input_file=input_file,
        output_file=output_file,
        params=params,
        workdir=workdir,
    )

    return output_path


@task(retries=1)
def geocode_stations(
    input_file: str = "table_data_2.json",
    output_file: str = "reconciled_table_2.json",
    column_name: str = "location",
    reconciliator_id: str = "geocodingHere",
    dataset_id: int = 2,
    workdir: str = DEFAULT_WORKDIR,
) -> str:
    """
    Geocode station locations using the HERE API.
    """
    params = {
        "COLUMN_NAME": column_name,
        "RECONCILIATOR_ID": reconciliator_id,
        "DATASET_ID": str(dataset_id),
    }

    output_path = run_docker_container(
        image=CONTAINER_IMAGES["geocode_stations"],
        input_file=input_file,
        output_file=output_file,
        params=params,
        workdir=workdir,
    )

    return output_path


@task(retries=1)
def fetch_historical_weather(
    input_file: str = "reconciled_table_2.json",
    output_file: str = "open_meteo_2.json",
    latitude_column: str = "latitude",
    longitude_column: str = "longitude",
    workdir: str = DEFAULT_WORKDIR,
) -> str:
    """
    Fetch historical weather data for the station locations using OpenMeteo API.
    """
    params = {
        "LATITUDE_COLUMN": latitude_column,
        "LONGITUDE_COLUMN": longitude_column,
    }

    output_path = run_docker_container(
        image=CONTAINER_IMAGES["fetch_historical_weather"],
        input_file=input_file,
        output_file=output_file,
        params=params,
        workdir=workdir,
    )

    return output_path


@task(retries=1)
def classify_land_use(
    input_file: str = "open_meteo_2.json",
    output_file: str = "land_use_2.json",
    workdir: str = DEFAULT_WORKDIR,
) -> str:
    """
    Classify the surrounding land use for each station using Geoapify API.
    """
    output_path = run_docker_container(
        image=CONTAINER_IMAGES["classify_land_use"],
        input_file=input_file,
        output_file=output_file,
        workdir=workdir,
    )

    return output_path


@task(retries=1)
def fetch_population_density(
    input_file: str = "land_use_2.json",
    output_file: str = "pop_density_2.json",
    workdir: str = DEFAULT_WORKDIR,
) -> str:
    """
    Add population-density context for each station using WorldPop API.
    """
    output_path = run_docker_container(
        image=CONTAINER_IMAGES["fetch_population_density"],
        input_file=input_file,
        output_file=output_file,
        workdir=workdir,
    )

    return output_path


@task(retries=1)
def calculate_risk_score(
    input_file: str = "pop_density_2.json",
    output_file: str = "column_extended_2.json",
    workdir: str = DEFAULT_WORKDIR,
) -> str:
    """
    Compute a composite environmental risk score.
    """
    output_path = run_docker_container(
        image=CONTAINER_IMAGES["calculate_risk_score"],
        input_file=input_file,
        output_file=output_file,
        workdir=workdir,
    )

    return output_path


@task(retries=1)
def save_environmental_dataset(
    input_file: str = "column_extended_2.json",
    output_file: str = "enriched_data_2.csv",
    workdir: str = DEFAULT_WORKDIR,
) -> str:
    """
    Materialize the final enriched environmental dataset.
    """
    output_path = run_docker_container(
        image=CONTAINER_IMAGES["save_environmental_dataset"],
        input_file=input_file,
        output_file=output_file,
        workdir=workdir,
    )

    return output_path


@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline(
    input_file: str = "stations.csv",
    workdir: str = DEFAULT_WORKDIR,
    dataset_id: int = 2,
) -> str:
    """
    Environmental Monitoring Network Pipeline.

    Enriches station data with geocoding, weather, land-use, and demographic
    context, then computes environmental risk scores and saves the final dataset.

    Pipeline steps:
    1. Load and modify stations (CSV to JSON)
    2. Geocode stations (HERE API)
    3. Fetch historical weather (OpenMeteo API)
    4. Classify land use (Geoapify API)
    5. Fetch population density (WorldPop API)
    6. Calculate risk score
    7. Save environmental dataset (CSV output)
    """
    # Step 1: Load and format station data
    table_data_path = load_and_modify_stations(
        input_file=input_file,
        output_file="table_data_2.json",
        dataset_id=dataset_id,
        workdir=workdir,
    )

    # Step 2: Geocode station locations
    geocoded_path = geocode_stations(
        input_file=table_data_path,
        output_file="reconciled_table_2.json",
        dataset_id=dataset_id,
        workdir=workdir,
    )

    # Step 3: Fetch historical weather data
    weather_path = fetch_historical_weather(
        input_file=geocoded_path,
        output_file="open_meteo_2.json",
        workdir=workdir,
    )

    # Step 4: Classify land use
    land_use_path = classify_land_use(
        input_file=weather_path,
        output_file="land_use_2.json",
        workdir=workdir,
    )

    # Step 5: Fetch population density
    pop_density_path = fetch_population_density(
        input_file=land_use_path,
        output_file="pop_density_2.json",
        workdir=workdir,
    )

    # Step 6: Calculate risk score
    risk_score_path = calculate_risk_score(
        input_file=pop_density_path,
        output_file="column_extended_2.json",
        workdir=workdir,
    )

    # Step 7: Save final dataset
    final_dataset_path = save_environmental_dataset(
        input_file=risk_score_path,
        output_file="enriched_data_2.csv",
        workdir=workdir,
    )

    return final_dataset_path


# Deployment scheduling note:
# To schedule this pipeline, create a deployment with a schedule:
#   prefect deployment build environmental_monitoring.py:environmental_monitoring_pipeline -n scheduled-deployment
#   prefect deployment apply environmental_monitoring_pipeline-deployment.yaml
# For cron-based scheduling, add --cron "0 6 * * *" for daily 6 AM runs
# For interval-based scheduling, add --interval 3600 for hourly runs


if __name__ == "__main__":
    result = environmental_monitoring_pipeline()
    print(f"Pipeline completed. Final dataset: {result}")