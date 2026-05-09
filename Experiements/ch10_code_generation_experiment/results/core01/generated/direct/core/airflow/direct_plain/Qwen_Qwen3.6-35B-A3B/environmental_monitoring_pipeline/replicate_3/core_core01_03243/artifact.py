from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="environmental_monitoring_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Enrich station data with geocoding, weather, land-use, and demographic context, then compute environmental risk scores and save a final dataset.",
    tags=["environmental_monitoring", "batch"],
) as dag:

    load_and_modify_stations = DockerOperator(
        task_id="load_and_modify_stations",
        image="env-monitor-pipeline/loader:latest",
        command=["python", "process.py", "--input", "/data/stations.csv", "--output", "/data/table_data_2.json"],
        environment={
            "DATASET_ID": "2",
            "DATE_COLUMN": "installation_date",
            "TABLE_NAME": "JOT_",
        },
        volumes={"/opt/airflow/data": {"bind": "/data", "mode": "rw"}},
        network_mode="host",
        retries=1,
    )

    geocode_stations = DockerOperator(
        task_id="geocode_stations",
        image="env-monitor-pipeline/geocoder:latest",
        command=["python", "geocode.py", "--input", "/data/table_data_2.json", "--output", "/data/reconciled_table_2.json"],
        environment={
            "COLUMN_NAME": "location",
            "RECONCILIATOR_ID": "geocodingHere",
            "DATASET_ID": "2",
            "HERE_API_KEY": "${HERE_API_KEY}",
        },
        volumes={"/opt/airflow/data": {"bind": "/data", "mode": "rw"}},
        network_mode="host",
        retries=1,
    )

    fetch_historical_weather = DockerOperator(
        task_id="fetch_historical_weather",
        image="env-monitor-pipeline/weather:latest",
        command=["python", "weather.py", "--input", "/data/reconciled_table_2.json", "--output", "/data/open_meteo_2.json"],
        environment={
            "OPEN_METEO_API_KEY": "${OPEN_METEO_API_KEY}",
        },
        volumes={"/opt/airflow/data": {"bind": "/data", "mode": "rw"}},
        network_mode="host",
        retries=1,
    )

    classify_land_use = DockerOperator(
        task_id="classify_land_use",
        image="env-monitor-pipeline/landuse:latest",
        command=["python", "landuse.py", "--input", "/data/open_meteo_2.json", "--output", "/data/land_use_2.json"],
        environment={
            "GEOAPIFY_API_KEY": "${GEOAPIFY_API_KEY}",
        },
        volumes={"/opt/airflow/data": {"bind": "/data", "mode": "rw"}},
        network_mode="host",
        retries=1,
    )

    fetch_population_density = DockerOperator(
        task_id="fetch_population_density",
        image="env-monitor-pipeline/popdensity:latest",
        command=["python", "popdensity.py", "--input", "/data/land_use_2.json", "--output", "/data/pop_density_2.json"],
        environment={
            "WORLDPOP_API_KEY": "${WORLDPOP_API_KEY}",
        },
        volumes={"/opt/airflow/data": {"bind": "/data", "mode": "rw"}},
        network_mode="host",
        retries=1,
    )

    calculate_risk_score = DockerOperator(
        task_id="calculate_risk_score",
        image="env-monitor-pipeline/risk:latest",
        command=["python", "risk.py", "--input", "/data/pop_density_2.json", "--output", "/data/column_extended_2.json"],
        environment={},
        volumes={"/opt/airflow/data": {"bind": "/data", "mode": "rw"}},
        network_mode="host",
        retries=1,
    )

    save_environmental_dataset = DockerOperator(
        task_id="save_environmental_dataset",
        image="env-monitor-pipeline/saver:latest",
        command=["python", "save.py", "--input", "/data/column_extended_2.json", "--output", "/data/enriched_data_2.csv"],
        environment={},
        volumes={"/opt/airflow/data": {"bind": "/data", "mode": "rw"}},
        network_mode="host",
        retries=1,
    )

    load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> classify_land_use >> fetch_population_density >> calculate_risk_score >> save_environmental_dataset