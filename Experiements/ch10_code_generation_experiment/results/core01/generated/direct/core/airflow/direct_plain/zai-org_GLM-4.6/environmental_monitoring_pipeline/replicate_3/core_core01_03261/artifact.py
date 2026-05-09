from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.docker import DockerOperator
from airflow.providers.filesystem.sensors.file import FileSensor

with DAG(
    dag_id="environmental_monitoring_pipeline",
    dag_display_name="environmental_monitoring_network_v1",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    default_args={
        "retries": 1,
    },
    tags=["environmental_monitoring"],
) as dag:
    
    # Sensor to check for input file
    wait_for_stations_csv = FileSensor(
        task_id="wait_for_stations_csv",
        filepath="stations.csv",
        poke_interval=30,
        timeout=300,
        mode="poke",
    )

    # Step 1: Load and modify stations
    load_and_modify_stations = DockerOperator(
        task_id="load_and_modify_stations",
        image="environmental/load_and_modify_stations:latest",
        command=[
            "--input", "stations.csv",
            "--output", "table_data_2.json",
            "--dataset_id", "2",
            "--date_column", "installation_date",
            "--table_name", "JOT_"
        ],
        mounts=[
            {"source": "/opt/airflow/dags/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    # Step 2: Geocode stations
    geocode_stations = DockerOperator(
        task_id="geocode_stations",
        image="environmental/geocode_stations:latest",
        command=[
            "--input", "table_data_2.json",
            "--output", "reconciled_table_2.json",
            "--column_name", "location",
            "--reconciliator_id", "geocodingHere",
            "--dataset_id", "2"
        ],
        mounts=[
            {"source": "/opt/airflow/dags/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
        environment={
            "HERE_API_KEY": "{{ var.value.here_api_key }}"
        },
    )

    # Step 3: Fetch historical weather
    fetch_historical_weather = DockerOperator(
        task_id="fetch_historical_weather",
        image="environmental/fetch_historical_weather:latest",
        command=[
            "--input", "reconciled_table_2.json",
            "--output", "open_meteo_2.json",
            "--latitude_column", "latitude",
            "--longitude_column", "longitude"
        ],
        mounts=[
            {"source": "/opt/airflow/dags/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    # Step 4: Classify land use
    classify_land_use = DockerOperator(
        task_id="classify_land_use",
        image="environmental/classify_land_use:latest",
        command=[
            "--input", "open_meteo_2.json",
            "--output", "land_use_2.json"
        ],
        mounts=[
            {"source": "/opt/airflow/dags/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
        environment={
            "GEOAPIFY_API_KEY": "{{ var.value.geoapify_api_key }}"
        },
    )

    # Step 5: Fetch population density
    fetch_population_density = DockerOperator(
        task_id="fetch_population_density",
        image="environmental/fetch_population_density:latest",
        command=[
            "--input", "land_use_2.json",
            "--output", "pop_density_2.json"
        ],
        mounts=[
            {"source": "/opt/airflow/dags/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
        environment={
            "WORLDPOP_API_KEY": "{{ var.value.worldpop_api_key }}"
        },
    )

    # Step 6: Calculate risk score
    calculate_risk_score = DockerOperator(
        task_id="calculate_risk_score",
        image="environmental/calculate_risk_score:latest",
        command=[
            "--input", "pop_density_2.json",
            "--output", "column_extended_2.json"
        ],
        mounts=[
            {"source": "/opt/airflow/dags/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    # Step 7: Save environmental dataset
    save_environmental_dataset = DockerOperator(
        task_id="save_environmental_dataset",
        image="environmental/save_environmental_dataset:latest",
        command=[
            "--input", "column_extended_2.json",
            "--output", "enriched_data_2.csv"
        ],
        mounts=[
            {"source": "/opt/airflow/dags/data", "target": "/data", "type": "bind"}
        ],
        working_dir="/data",
        do_xcom_push=False,
    )

    # Define dependencies
    wait_for_stations_csv >> load_and_modify_stations
    load_and_modify_stations >> geocode_stations
    geocode_stations >> fetch_historical_weather
    fetch_historical_weather >> classify_land_use
    classify_land_use >> fetch_population_density
    fetch_population_density >> calculate_risk_score
    calculate_risk_score >> save_environmental_dataset