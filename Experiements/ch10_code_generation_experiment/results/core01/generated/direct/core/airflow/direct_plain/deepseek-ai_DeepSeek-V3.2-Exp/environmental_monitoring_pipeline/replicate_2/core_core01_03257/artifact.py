from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.docker import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='environmental_monitoring_pipeline',
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context, then compute environmental risk scores.',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:

    # Sensor to wait for input file
    wait_for_stations_file = FileSensor(
        task_id='wait_for_stations_file',
        filepath='stations.csv',
        poke_interval=30,
        timeout=600,
        mode='poke',
    )

    # Step 1: load_and_modify_stations
    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='unknown_image:latest',  # Placeholder: replace with actual image
        command=[
            'python', 'load_and_modify.py',
            '--input', '/data/stations.csv',
            '--output', '/data/table_data_2.json',
            '--dataset_id', '2',
            '--date_column', 'installation_date',
            '--table_name', 'JOT_'
        ],
        environment={
            'DATASET_ID': '2',
        },
        volumes=['/path/to/local/data:/data'],  # Placeholder: adjust mount path
        network_mode='bridge',
        retries=1,
    )

    # Step 2: geocode_stations
    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='unknown_image:latest',  # Placeholder: replace with actual image
        command=[
            'python', 'geocode.py',
            '--input', '/data/table_data_2.json',
            '--output', '/data/reconciled_table_2.json',
            '--column_name', 'location',
            '--reconciliator_id', 'geocodingHere',
            '--dataset_id', '2'
        ],
        environment={
            'HERE_API_KEY': '{{ var.value.get("here_api_key", "") }}',  # Assumes Airflow Variable
        },
        volumes=['/path/to/local/data:/data'],
        network_mode='bridge',
        retries=1,
    )

    # Step 3: fetch_historical_weather
    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='unknown_image:latest',  # Placeholder: replace with actual image
        command=[
            'python', 'fetch_weather.py',
            '--input', '/data/reconciled_table_2.json',
            '--output', '/data/open_meteo_2.json'
        ],
        environment={
            'OPENMETEO_API_KEY': '{{ var.value.get("openmeteo_api_key", "") }}',
        },
        volumes=['/path/to/local/data:/data'],
        network_mode='bridge',
        retries=1,
    )

    # Step 4: classify_land_use
    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='unknown_image:latest',  # Placeholder: replace with actual image
        command=[
            'python', 'classify_land_use.py',
            '--input', '/data/open_meteo_2.json',
            '--output', '/data/land_use_2.json'
        ],
        environment={
            'GEOAPIFY_API_KEY': '{{ var.value.get("geoapify_api_key", "") }}',
        },
        volumes=['/path/to/local/data:/data'],
        network_mode='bridge',
        retries=1,
    )

    # Step 5: fetch_population_density
    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='unknown_image:latest',  # Placeholder: replace with actual image
        command=[
            'python', 'fetch_population.py',
            '--input', '/data/land_use_2.json',
            '--output', '/data/pop_density_2.json'
        ],
        environment={
            'WORLDPOP_API_KEY': '{{ var.value.get("worldpop_api_key", "") }}',
        },
        volumes=['/path/to/local/data:/data'],
        network_mode='bridge',
        retries=1,
    )

    # Step 6: calculate_risk_score
    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='unknown_image:latest',  # Placeholder: replace with actual image
        command=[
            'python', 'calculate_risk.py',
            '--input', '/data/pop_density_2.json',
            '--output', '/data/column_extended_2.json'
        ],
        volumes=['/path/to/local/data:/data'],
        network_mode='bridge',
        retries=1,
    )

    # Step 7: save_environmental_dataset
    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='unknown_image:latest',  # Placeholder: replace with actual image
        command=[
            'python', 'save_dataset.py',
            '--input', '/data/column_extended_2.json',
            '--output', '/data/enriched_data_2.csv'
        ],
        volumes=['/path/to/local/data:/data'],
        network_mode='bridge',
        retries=1,
    )

    # Define task dependencies
    wait_for_stations_file >> load_and_modify_stations
    load_and_modify_stations >> geocode_stations
    geocode_stations >> fetch_historical_weather
    fetch_historical_weather >> classify_land_use
    classify_land_use >> fetch_population_density
    fetch_population_density >> calculate_risk_score
    calculate_risk_score >> save_environmental_dataset