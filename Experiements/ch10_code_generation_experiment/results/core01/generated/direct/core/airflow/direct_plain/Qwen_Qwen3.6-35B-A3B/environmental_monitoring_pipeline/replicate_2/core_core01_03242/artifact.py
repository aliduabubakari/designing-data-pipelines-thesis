from datetime import datetime
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'start_date': datetime(2023, 1, 1),
}

with DAG(
    dag_id='environmental_monitoring_pipeline',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context, then compute environmental risk scores and save a final dataset.',
    tags=['environmental_monitoring', 'batch'],
) as dag:

    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='env_monitor_loader:latest',  # Placeholder image; replace with actual container registry image
        command=['python', 'process_stations.py', '--dataset_id', '2', '--date_column', 'installation_date', '--table_name', 'JOT_'],
        volumes={'/workspace': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        environment={
            'INPUT_FILE': '/data/stations.csv',
            'OUTPUT_FILE': '/data/table_data_2.json',
        },
    )

    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='env_monitor_geocoder:latest',  # Placeholder image; replace with actual container registry image
        command=['python', 'geocode.py', '--column_name', 'location', '--reconciliator_id', 'geocodingHere', '--dataset_id', '2'],
        volumes={'/workspace': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        environment={
            'INPUT_FILE': '/data/table_data_2.json',
            'OUTPUT_FILE': '/data/reconciled_table_2.json',
            'HERE_API_KEY': '{{ var.value.here_api_key }}',
        },
    )

    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='env_monitor_weather:latest',  # Placeholder image; replace with actual container registry image
        command=['python', 'fetch_weather.py', '--lat_column', 'latitude', '--lon_column', 'longitude'],
        volumes={'/workspace': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        environment={
            'INPUT_FILE': '/data/reconciled_table_2.json',
            'OUTPUT_FILE': '/data/open_meteo_2.json',
            'OPEN_METEO_API_KEY': '{{ var.value.open_meteo_api_key }}',
        },
    )

    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='env_monitor_landuse:latest',  # Placeholder image; replace with actual container registry image
        command=['python', 'classify_land_use.py', '--spatial_lookup', 'config'],
        volumes={'/workspace': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        environment={
            'INPUT_FILE': '/data/open_meteo_2.json',
            'OUTPUT_FILE': '/data/land_use_2.json',
            'GEOAPIFY_API_KEY': '{{ var.value.geoapify_api_key }}',
        },
    )

    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='env_monitor_population:latest',  # Placeholder image; replace with actual container registry image
        command=['python', 'fetch_population.py'],
        volumes={'/workspace': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        environment={
            'INPUT_FILE': '/data/land_use_2.json',
            'OUTPUT_FILE': '/data/pop_density_2.json',
            'WORLDPOP_API_KEY': '{{ var.value.worldpop_api_key }}',
        },
    )

    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='env_monitor_scorer:latest',  # Placeholder image; replace with actual container registry image
        command=['python', 'calculate_risk.py', '--formula', 'composite'],
        volumes={'/workspace': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        environment={
            'INPUT_FILE': '/data/pop_density_2.json',
            'OUTPUT_FILE': '/data/column_extended_2.json',
        },
    )

    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='env_monitor_saver:latest',  # Placeholder image; replace with actual container registry image
        command=['python', 'save_dataset.py'],
        volumes={'/workspace': {'bind': '/data', 'mode': 'rw'}},
        network_mode='bridge',
        environment={
            'INPUT_FILE': '/data/column_extended_2.json',
            'OUTPUT_FILE': '/data/enriched_data_2.csv',
        },
    )

    load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> classify_land_use >> fetch_population_density >> calculate_risk_score >> save_environmental_dataset