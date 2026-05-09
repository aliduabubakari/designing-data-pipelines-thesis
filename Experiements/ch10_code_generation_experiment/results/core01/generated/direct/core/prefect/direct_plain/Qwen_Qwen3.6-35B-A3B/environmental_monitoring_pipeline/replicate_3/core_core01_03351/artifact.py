import subprocess
from prefect import flow, task

# File path constants for data artifacts
STATIONS_CSV = "stations.csv"
TABLE_DATA_JSON = "table_data_2.json"
RECONCILED_TABLE_JSON = "reconciled_table_2.json"
OPEN_METEO_JSON = "open_meteo_2.json"
LAND_USE_JSON = "land_use_2.json"
POP_DENSITY_JSON = "pop_density_2.json"
COLUMN_EXTENDED_JSON = "column_extended_2.json"
ENRICHED_DATA_CSV = "enriched_data_2.csv"

CONTAINER_IMAGE = "env-monitoring-image:latest"


@task(retries=1)
def load_and_modify_stations():
    """Ingest and format station data from CSV into a structured JSON form."""
    # Mechanism: container_run
    # Parameters: dataset_id=2, date_column=installation_date, table_name=JOT_
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{STATIONS_CSV}:/input/{STATIONS_CSV}",
        "-v", f"{TABLE_DATA_JSON}:/output/{TABLE_DATA_JSON}",
        CONTAINER_IMAGE,
        "--dataset_id", "2",
        "--date_column", "installation_date",
        "--table_name", "JOT_"
    ]
    subprocess.run(cmd, check=True)
    return TABLE_DATA_JSON


@task(retries=1)
def geocode_stations():
    """Geocode station locations using the HERE API."""
    # Mechanism: container_run
    # Parameters: column_name=location, reconciliator_id=geocodingHere, dataset_id=2
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{TABLE_DATA_JSON}:/input/{TABLE_DATA_JSON}",
        "-v", f"{RECONCILED_TABLE_JSON}:/output/{RECONCILED_TABLE_JSON}",
        CONTAINER_IMAGE,
        "--column_name", "location",
        "--reconciliator_id", "geocodingHere",
        "--dataset_id", "2"
    ]
    subprocess.run(cmd, check=True)
    return RECONCILED_TABLE_JSON


@task(retries=1)
def fetch_historical_weather():
    """Fetch historical weather data for the station locations."""
    # Mechanism: container_run
    # Parameters: observed latitude and longitude column settings
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{RECONCILED_TABLE_JSON}:/input/{RECONCILED_TABLE_JSON}",
        "-v", f"{OPEN_METEO_JSON}:/output/{OPEN_METEO_JSON}",
        CONTAINER_IMAGE,
        "--lat_col", "latitude",
        "--lon_col", "longitude"
    ]
    subprocess.run(cmd, check=True)
    return OPEN_METEO_JSON


@task(retries=1)
def classify_land_use():
    """Classify the surrounding land use for each station."""
    # Mechanism: container_run
    # Parameters: observed spatial lookup configuration implied by the evidence
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{OPEN_METEO_JSON}:/input/{OPEN_METEO_JSON}",
        "-v", f"{LAND_USE_JSON}:/output/{LAND_USE_JSON}",
        CONTAINER_IMAGE,
        "--spatial_lookup", "geoapify"
    ]
    subprocess.run(cmd, check=True)
    return LAND_USE_JSON


@task(retries=1)
def fetch_population_density():
    """Add population-density context for each station."""
    # Mechanism: container_run
    # Parameters: none fully specified beyond file routing
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{LAND_USE_JSON}:/input/{LAND_USE_JSON}",
        "-v", f"{POP_DENSITY_JSON}:/output/{POP_DENSITY_JSON}",
        CONTAINER_IMAGE
    ]
    subprocess.run(cmd, check=True)
    return POP_DENSITY_JSON


@task(retries=1)
def calculate_risk_score():
    """Compute a composite environmental risk score."""
    # Mechanism: container_run
    # Parameters: scoring formula unspecified
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{POP_DENSITY_JSON}:/input/{POP_DENSITY_JSON}",
        "-v", f"{COLUMN_EXTENDED_JSON}:/output/{COLUMN_EXTENDED_JSON}",
        CONTAINER_IMAGE,
        "--scoring_formula", "default_weighted_sum"
    ]
    subprocess.run(cmd, check=True)
    return COLUMN_EXTENDED_JSON


@task(retries=1)
def save_environmental_dataset():
    """Materialize the final enriched environmental dataset."""
    # Mechanism: container_run
    # Parameters: none observed
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{COLUMN_EXTENDED_JSON}:/input/{COLUMN_EXTENDED_JSON}",
        "-v", f"{ENRICHED_DATA_CSV}:/output/{ENRICHED_DATA_CSV}",
        CONTAINER_IMAGE
    ]
    subprocess.run(cmd, check=True)
    return ENRICHED_DATA_CSV


@flow(name="environmental_monitoring_network_v1")
def environmental_monitoring_pipeline():
    """
    Enrich station data with geocoding, weather, land-use, and demographic context,
    then compute environmental risk scores and save a final dataset.
    
    Note: Schedule type is unknown. Deployment scheduling should be configured 
    via `prefect deployment create` or the Prefect UI.
    Note: Parallelism pattern (.submit() + gather()) is available for non-linear 
    topologies, but this pipeline follows a strict linear execution model.
    """
    step1 = load_and_modify_stations()
    step2 = geocode_stations()
    step3 = fetch_historical_weather()
    step4 = classify_land_use()
    step5 = fetch_population_density()
    step6 = calculate_risk_score()
    step7 = save_environmental_dataset()

    return step7


if __name__ == "__main__":
    environmental_monitoring_pipeline()