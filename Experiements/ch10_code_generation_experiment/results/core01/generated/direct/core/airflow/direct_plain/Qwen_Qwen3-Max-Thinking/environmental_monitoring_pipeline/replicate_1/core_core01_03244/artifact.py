from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    "owner": "environmental_monitoring",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="environmental_monitoring_network_v1",
    default_args=default_args,
    description="Enrich station data with geocoding, weather, land-use, and demographic context, then compute environmental risk scores.",
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=["environmental_monitoring"],
) as dag:

    load_and_modify_stations = DockerOperator(
        task_id="load_and_modify_stations",
        image="environmental-pipeline:latest",
        command=[
            "python",
            "load_and_modify_stations.py",
            "--input", "stations.csv",
            "--output", "table_data_2.json",
            "--dataset_id", "2",
            "--date_column", "installation_date",
            "--table_name", "JOT_",
        ],
        mounts=[
            {
                "type": "bind",
                "source": "/data/station-data",
                "target": "/data",
            }
        ],
        network_mode="bridge",
        auto_remove=True,
    )

    geocode_stations = DockerOperator(
        task_id="geocode_stations",
        image="environmental-pipeline:latest",
        command=[
            "python",
            "geocode_stations.py",
            "--input", "table_data_2.json",
            "--output", "reconciled_table_2.json",
            "--column_name", "location",
            "--reconciliator_id", "geocodingHere",
            "--dataset_id", "2",
        ],
        mounts=[
            {
                "type": "bind",
                "source": "/data/station-data",
                "target": "/data",
            }
        ],
        network_mode="bridge",
        auto_remove=True,
    )

    fetch_historical_weather = DockerOperator(
        task_id="fetch_historical_weather",
        image="environmental-pipeline:latest",
        command=[
            "python",
            "fetch_historical_weather.py",
            "--input", "reconciled_table_2.json",
            "--output", "open_meteo_2.json",
        ],
        mounts=[
            {
                "type": "bind",
                "source": "/data/station-data",
                "target": "/data",
            }
        ],
        network_mode="bridge",
        auto_remove=True,
    )

    classify_land_use = DockerOperator(
        task_id="classify_land_use",
        image="environmental-pipeline:latest",
        command=[
            "python",
            "classify_land_use.py",
            "--input", "open_meteo_2.json",
            "--output", "land_use_2.json",
        ],
        mounts=[
            {
                "type": "bind",
                "source": "/data/station-data",
                "target": "/data",
            }
        ],
        network_mode="bridge",
        auto_remove=True,
    )

    fetch_population_density = DockerOperator(
        task_id="fetch_population_density",
        image="environmental-pipeline:latest",
        command=[
            "python",
            "fetch_population_density.py",
            "--input", "land_use_2.json",
            "--output", "pop_density_2.json",
        ],
        mounts=[
            {
                "type": "bind",
                "source": "/data/station-data",
                "target": "/data",
            }
        ],
        network_mode="bridge",
        auto_remove=True,
    )

    calculate_risk_score = DockerOperator(
        task_id="calculate_risk_score",
        image="environmental-pipeline:latest",
        command=[
            "python",
            "calculate_risk_score.py",
            "--input", "pop_density_2.json",
            "--output", "column_extended_2.json",
        ],
        mounts=[
            {
                "type": "bind",
                "source": "/data/station-data",
                "target": "/data",
            }
        ],
        network_mode="bridge",
        auto_remove=True,
    )

    save_environmental_dataset = DockerOperator(
        task_id="save_environmental_dataset",
        image="environmental-pipeline:latest",
        command=[
            "python",
            "save_environmental_dataset.py",
            "--input", "column_extended_2.json",
            "--output", "enriched_data_2.csv",
        ],
        mounts=[
            {
                "type": "bind",
                "source": "/data/station-data",
                "target": "/data",
            }
        ],
        network_mode="bridge",
        auto_remove=True,
    )

    (
        load_and_modify_stations
        >> geocode_stations
        >> fetch_historical_weather
        >> classify_land_use
        >> fetch_population_density
        >> calculate_risk_score
        >> save_environmental_dataset
    )