from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": 300,
}

with DAG(
    dag_id="environmental_monitoring_pipeline",
    default_args=default_args,
    description="Enrich station data with geocoding, weather, land-use, and demographic context",
    schedule_interval=None,
    catchup=False,
    start_date=days_ago(1),
    tags=["environmental_monitoring"],
) as dag:

    # Note: Docker images, commands, and environment variables need to be configured
    # based on actual container implementations. Placeholders are used below.

    with TaskGroup("enrichment_chain") as enrichment_chain:
        load_and_modify_stations = DockerOperator(
            task_id="load_and_modify_stations",
            image="data-enricher:latest",  # Replace with actual image
            command="python -m data_pipeline.load_and_modify_stations",  # Replace with actual command
            environment={
                "DATASET_ID": "2",
                "DATE_COLUMN": "installation_date",
                "TABLE_NAME": "JOT_",
                "INPUT_FILE": "/data/stations.csv",
                "OUTPUT_FILE": "/data/table_data_2.json",
            },
            volumes=["/host/data:/data"],  # Replace with actual volume mounts
            network_mode="host",  # Adjust based on network requirements
            auto_remove=True,
            tty=True,
        )

        geocode_stations = DockerOperator(
            task_id="geocode_stations",
            image="geocoder:latest",  # Replace with actual image
            command="python -m geocoding.geocode_stations",  # Replace with actual command
            environment={
                "DATASET_ID": "2",
                "COLUMN_NAME": "location",
                "RECONCILIATOR_ID": "geocodingHere",
                "INPUT_FILE": "/data/table_data_2.json",
                "OUTPUT_FILE": "/data/reconciled_table_2.json",
                "HERE_API_KEY": "{{ var.value.here_api_key }}",  # Use Airflow variable for API key
            },
            volumes=["/host/data:/data"],
            network_mode="host",
            auto_remove=True,
            tty=True,
        )

        fetch_historical_weather = DockerOperator(
            task_id="fetch_historical_weather",
            image="weather-fetcher:latest",  # Replace with actual image
            command="python -m weather.fetch_historical_weather",  # Replace with actual command
            environment={
                "DATASET_ID": "2",
                "LAT_COLUMN": "latitude",  # Adjust based on actual column names
                "LON_COLUMN": "longitude",  # Adjust based on actual column names
                "INPUT_FILE": "/data/reconciled_table_2.json",
                "OUTPUT_FILE": "/data/open_meteo_2.json",
                "OPENMETEO_API_URL": "https://api.open-meteo.com/v1/forecast",
            },
            volumes=["/host/data:/data"],
            network_mode="host",
            auto_remove=True,
            tty=True,
        )

        classify_land_use = DockerOperator(
            task_id="classify_land_use",
            image="land-use-classifier:latest",  # Replace with actual image
            command="python -m land_use.classify_land_use",  # Replace with actual command
            environment={
                "DATASET_ID": "2",
                "INPUT_FILE": "/data/open_meteo_2.json",
                "OUTPUT_FILE": "/data/land_use_2.json",
                "GEOAPIFY_API_KEY": "{{ var.value.geoapify_api_key }}",  # Use Airflow variable
                "GEOAPIFY_URL": "https://api.geoapify.com/v2/",
            },
            volumes=["/host/data:/data"],
            network_mode="host",
            auto_remove=True,
            tty=True,
        )

        fetch_population_density = DockerOperator(
            task_id="fetch_population_density",
            image="population-fetcher:latest",  # Replace with actual image
            command="python -m population.fetch_population_density",  # Replace with actual command
            environment={
                "DATASET_ID": "2",
                "INPUT_FILE": "/data/land_use_2.json",
                "OUTPUT_FILE": "/data/pop_density_2.json",
                "WORLDPOP_API_URL": "https://api.worldpop.org/v1/",
            },
            volumes=["/host/data:/data"],
            network_mode="host",
            auto_remove=True,
            tty=True,
        )

        calculate_risk_score = DockerOperator(
            task_id="calculate_risk_score",
            image="risk-calculator:latest",  # Replace with actual image
            command="python -m risk.calculate_risk_score",  # Replace with actual command
            environment={
                "DATASET_ID": "2",
                "INPUT_FILE": "/data/pop_density_2.json",
                "OUTPUT_FILE": "/data/column_extended_2.json",
                # Add risk scoring parameters as needed
            },
            volumes=["/host/data:/data"],
            network_mode="host",
            auto_remove=True,
            tty=True,
        )

        save_environmental_dataset = DockerOperator(
            task_id="save_environmental_dataset",
            image="dataset-saver:latest",  # Replace with actual image
            command="python -m dataset.save_environmental_dataset",  # Replace with actual command
            environment={
                "DATASET_ID": "2",
                "INPUT_FILE": "/data/column_extended_2.json",
                "OUTPUT_FILE": "/data/enriched_data_2.csv",
            },
            volumes=["/host/data:/data"],
            network_mode="host",
            auto_remove=True,
            tty=True,
        )

        # Define linear dependencies within the task group
        load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> classify_land_use >> fetch_population_density >> calculate_risk_score >> save_environmental_dataset

    # Set the task group as the root task
    enrichment_chain