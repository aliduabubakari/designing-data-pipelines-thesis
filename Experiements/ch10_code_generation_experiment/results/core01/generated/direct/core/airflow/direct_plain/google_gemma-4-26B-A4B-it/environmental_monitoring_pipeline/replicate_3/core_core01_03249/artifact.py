from datetime import datetime
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'environmental_monitoring',
    'depends_on_past': False,
    'retries': 1,
}

# DAG Definition
with DAG(
    dag_id='environmental_monitoring_network_v1',
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['environmental_monitoring', 'enrichment'],
) as dag:

    start_pipeline = EmptyOperator(task_id='start_pipeline')

    # 1. load_and_modify_stations
    # Mechanism: container_run
    # Inputs: stations.csv -> Outputs: table_data_2.json
    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='environmental-monitoring/loader:latest',
        command='python main.py --dataset_id 2 --date_column installation_date --table_name JOT_',
        environment={
            'INPUT_FILE': 'stations.csv',
            'OUTPUT_FILE': 'table_data_2.json'
        },
        network_mode='bridge'
    )

    # 2. geocode_stations
    # Mechanism: container_run
    # Inputs: table_data_2.json -> Outputs: reconciled_table_2.json
    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='environmental-monitoring/geocoder:latest',
        command='python main.py --column_name location --reconciliator_id geocodingHere --dataset_id 2',
        environment={
            'INPUT_FILE': 'table_data_2.json',
            'OUTPUT_FILE': 'reconciled_table_2.json'
        },
        network_mode='bridge'
    )

    # 3. fetch_historical_weather
    # Mechanism: container_run
    # Inputs: reconciled_table_2.json -> Outputs: open_meteo_2.json
    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='environmental-monitoring/weather-fetcher:latest',
        command='python main.py --api open_meteo',
        environment={
            'INPUT_FILE': 'reconciled_table_2.json',
            'OUTPUT_FILE': 'open_meteo_2.json'
        },
        network_mode='bridge'
    )

    # 4. classify_land_use
    # Mechanism: container_run
    # Inputs: open_meteo_2.json -> Outputs: land_use_2.json
    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='environmental-monitoring/land-use-classifier:latest',
        command='python main.py --api geoapify',
        environment={
            'INPUT_FILE': 'open_meteo_2.json',
            'OUTPUT_FILE': 'land_use_2.json'
        },
        network_mode='bridge'
    )

    # 5. fetch_population_density
    # Mechanism: container_run
    # Inputs: land_use_2.json -> Outputs: pop_density_2.json
    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='environmental-monitoring/pop-density-fetcher:latest',
        command='python main.py --api worldpop',
        environment={
            'INPUT_FILE': 'land_use_2.json',
            'OUTPUT_FILE': 'pop_density_2.json'
        },
        network_mode='bridge'
    )

    # 6. calculate_risk_score
    # Mechanism: container_run
    # Inputs: pop_density_2.json -> Outputs: column_extended_2.json
    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='environmental-monitoring/risk-calculator:latest',
        command='python main.py --mode composite',
        environment={
            'INPUT_FILE': 'pop_density_2.json',
            'OUTPUT_FILE': 'column_extended_2.json'
        },
        network_mode='bridge'
    )

    # 7. save_environmental_dataset
    # Mechanism: container_run
    # Inputs: column_extended_2.json -> Outputs: enriched_data_2.csv
    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='environmental-monitoring/data-saver:latest',
        command='python main.py --format csv',
        environment={
            'INPUT_FILE': 'column_extended_2.json',
            'OUTPUT_FILE': 'enriched_data_2.csv'
        },
        network_mode='bridge'
    )

    end_pipeline = EmptyOperator(task_id='end_pipeline')

    # Explicit Dependencies
    start_pipeline >> load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> \
    classify_land_use >> fetch_population_density >> calculate_risk_score >> \
    save_environmental_dataset >> end_pipeline