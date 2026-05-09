from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator

with DAG(
    dag_id="environmental_monitoring_pipeline",
    dag_display_name="environmental_monitoring_network_v1",
    description="Enrich station data with geocoding, weather, land-use, and demographic context, then compute environmental risk scores and save a final dataset.",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=5),
    },
    tags=["environmental_monitoring"],
) as dag:
    
    load_and_modify_stations = DockerOperator(
        task_id="load_and_modify_stations",
        image="environmental/load-modify-stations:latest",
        command=[
            "python", "process.py",
            "--input", "/data/stations.csv",
            "--output", "/data/table_data_2.json",
            "--dataset_id", "2",
            "--date_column", "installation_date",
            "--table_name", "JOT_"
        ],
        mounts=[
            {"source": "/opt/airflow/data", "target": "/data", "type": "bind"}
        ],
        network_mode="bridge",
        do_xcom_push=False,
    )
    
    geocode_stations = DockerOperator(
        task_id="geocode_stations",
        image="environmental/geocode-stations:latest",
        command=[
            "python", "geocode.py",
            "--input", "/data/table_data_2.json",
            "--output", "/data/reconciled_table_2.json",
            "--column_name", "location",
            "--reconciliator_id", "geocodingHere",
            "--dataset_id", "2"
        ],
        mounts=[
            {"source": "/opt/airflow/data", "target": "/data", "type": "bind"}
        ],
        network_mode="bridge",
        do_xcom_push=False,
    )
    
    fetch_historical_weather = DockerOperator(
        task_id="fetch_historical_weather",
        image="environmental/fetch-weather:latest",
        command=[
            "python", "fetch_weather.py",
            "--input", "/data/reconciled_table_2.json",
            "--output", "/data/open_meteo_2.json",
            "--lat_column", "latitude",
            "--lon_column", "longitude"
        ],
        mounts=[
            {"source": "/opt/airflow/data", "target": "/data", "type": "bind"}
        ],
        network_mode="bridge",
        do_xcom_push=False,
    )
    
    classify_land_use = DockerOperator(
        task_id="classify_land_use",
        image="environmental/classify-land-use:latest",
        command=[
            "python", "classify_land_use.py",
            "--input", "/data/open_meteo_2.json",
            "--output", "/data/land_use_2.json"
        ],
        mounts=[
            {"source": "/opt/airflow/data", "target": "/data", "type": "bind"}
        ],
        network_mode="bridge",
        do_xcom_push=False,
    )
    
    fetch_population_density = DockerOperator(
        task_id="fetch_population_density",
        image="environmental/fetch-population:latest",
        command=[
            "python", "fetch_population.py",
            "--input", "/data/land_use_2.json",
            "--output", "/data/pop_density_2.json"
        ],
        mounts=[
            {"source": "/opt/airflow/data", "target": "/data", "type": "bind"}
        ],
        network_mode="bridge",
        do_xcom_push=False,
    )
    
    calculate_risk_score = DockerOperator(
        task_id="calculate_risk_score",
        image="environmental/calculate-risk:latest",
        command=[
            "python", "calculate_risk.py",
            "--input", "/data/pop_density_2.json",
            "--output", "/data/column_extended_2.json"
        ],
        mounts=[
            {"source": "/opt/airflow/data", "target": "/data", "type": "bind"}
        ],
        network_mode="bridge",
        do_xcom_push=False,
    )
    
    save_environmental_dataset = DockerOperator(
        task_id="save_environmental_dataset",
        image="environmental/save-dataset:latest",
        command=[
            "python", "save_dataset.py",
            "--input", "/data/column_extended_2.json",
            "--output", "/data/enriched_data_2.csv"
        ],
        mounts=[
            {"source": "/opt/airflow/data", "target": "/data", "type": "bind"}
        ],
        network_mode="bridge",
        do_xcom_push=False,
    )
    
    # Define the linear dependencies
    load_and_modify_stations >> geocode_stations
    geocode_stations >> fetch_historical_weather
    fetch_historical_weather >> classify_land_use
    classify_land_use >> fetch_population_density
    fetch_population_density >> calculate_risk_score
    calculate_risk_score >> save_environmental_dataset