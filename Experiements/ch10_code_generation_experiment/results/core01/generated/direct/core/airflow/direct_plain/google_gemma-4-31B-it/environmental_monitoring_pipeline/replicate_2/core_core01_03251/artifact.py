from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='environmental_monitoring_pipeline',
    name='environmental_monitoring_network_v1',
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context',
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:

    # Common configuration for Docker containers
    # Since specific images are not provided, we use a placeholder image
    # and mount a local workspace to handle the file-based data artifacts.
    DOCKER_IMAGE = "env_monitoring_tool:latest"
    DOCKER_NETWORK = "bridge"
    WORKSPACE_MOUNT = "/opt/airflow/data"

    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image=DOCKER_IMAGE,
        command="python process_stations.py --dataset_id 2 --date_column installation_date --table_name JOT_",
        mounts=[f"{WORKSPACE_MOUNT}:/data"],
        network_mode=DOCKER_NETWORK,
        # Inputs: stations.csv -> Outputs: table_data_2.json
    )

    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image=DOCKER_IMAGE,
        command="python geocode.py --column_name location --reconciliator_id geocodingHere --dataset_id 2",
        mounts=[f"{WORKSPACE_MOUNT}:/data"],
        network_mode=DOCKER_NETWORK,
        # Inputs: table_data_2.json -> Outputs: reconciled_table_2.json
    )

    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image=DOCKER_IMAGE,
        command="python fetch_weather.py",
        mounts=[f"{WORKSPACE_MOUNT}:/data"],
        network_mode=DOCKER_NETWORK,
        # Inputs: reconciled_table_2.json -> Outputs: open_meteo_2.json
    )

    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image=DOCKER_IMAGE,
        command="python classify_land.py",
        mounts=[f"{WORKSPACE_MOUNT}:/data"],
        network_mode=DOCKER_NETWORK,
        # Inputs: open_meteo_2.json -> Outputs: land_use_2.json
    )

    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image=DOCKER_IMAGE,
        command="python fetch_pop_density.py",
        mounts=[f"{WORKSPACE_MOUNT}:/data"],
        network_mode=DOCKER_NETWORK,
        # Inputs: land_use_2.json -> Outputs: pop_density_2.json
    )

    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image=DOCKER_IMAGE,
        command="python calculate_risk.py",
        mounts=[f"{WORKSPACE_MOUNT}:/data"],
        network_mode=DOCKER_NETWORK,
        # Inputs: pop_density_2.json -> Outputs: column_extended_2.json
    )

    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image=DOCKER_IMAGE,
        command="python save_dataset.py",
        mounts=[f"{WORKSPACE_MOUNT}:/data"],
        network_mode=DOCKER_NETWORK,
        # Inputs: column_extended_2.json -> Outputs: enriched_data_2.csv
    )

    # Define the linear dependency chain
    load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> \
    classify_land_use >> fetch_population_density >> calculate_risk_score >> \
    save_environmental_dataset