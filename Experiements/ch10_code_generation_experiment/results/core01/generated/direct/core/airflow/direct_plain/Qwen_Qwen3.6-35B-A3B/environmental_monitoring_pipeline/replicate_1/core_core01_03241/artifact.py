from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Note: Image names, API keys, and exact container commands are placeholders.
# Replace with actual registry images, command scripts, and Airflow variables/secrets.
# The filesystem mount assumes a local workspace directory exists on the Airflow worker.

default_args = {
    'owner': 'data_engineering',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2023, 1, 1),
}

with DAG(
    dag_id='environmental_monitoring_pipeline',
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context, then compute environmental risk scores and save a final dataset.',
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring', 'batch', 'v1'],
) as dag:

    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='env-monitoring-loader:latest',
        command=[
            'python', 'loader.py',
            '--dataset_id', '2',
            '--date_column', 'installation_date',
            '--table_name', 'JOT_'
        ],
        volumes={'/local/workspace': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'DATASET_ID': '2',
            'DATE_COLUMN': 'installation_date',
            'TABLE_NAME': 'JOT_'
        },
        network_mode='bridge',
        dag=dag,
    )

    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='env-monitoring-geocoder:latest',
        command=[
            'python', 'geocode.py',
            '--column_name', 'location',
            '--reconciliator_id', 'geocodingHere',
            '--dataset_id', '2'
        ],
        volumes={'/local/workspace': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'COLUMN_NAME': 'location',
            'RECONCILIATOR_ID': 'geocodingHere',
            'DATASET_ID': '2',
            'HERE_API_KEY': '{{ var.value.here_api_key }}'
        },
        network_mode='bridge',
        dag=dag,
    )

    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='env-monitoring-weather:latest',
        command=[
            'python', 'weather.py',
            '--input', '/data/reconciled_table_2.json',
            '--output', '/data/open_meteo_2.json'
        ],
        volumes={'/local/workspace': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'OPENMETEO_API_KEY': '{{ var.value.openmeteo_api_key }}'
        },
        network_mode='bridge',
        dag=dag,
    )

    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='env-monitoring-landuse:latest',
        command=[
            'python', 'landuse.py',
            '--input', '/data/open_meteo_2.json',
            '--output', '/data/land_use_2.json'
        ],
        volumes={'/local/workspace': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'GEOAPIFY_API_KEY': '{{ var.value.geoapify_api_key }}'
        },
        network_mode='bridge',
        dag=dag,
    )

    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='env-monitoring-popdensity:latest',
        command=[
            'python', 'popdensity.py',
            '--input', '/data/land_use_2.json',
            '--output', '/data/pop_density_2.json'
        ],
        volumes={'/local/workspace': {'bind': '/data', 'mode': 'rw'}},
        environment={
            'WORLDPOP_API_KEY': '{{ var.value.worldpop_api_key }}'
        },
        network_mode='bridge',
        dag=dag,
    )

    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='env-monitoring-risk:latest',
        command=[
            'python', 'risk.py',
            '--input', '/data/pop_density_2.json',
            '--output', '/data/column_extended_2.json'
        ],
        volumes={'/local/workspace': {'bind': '/data', 'mode': 'rw'}},
        environment={},
        network_mode='bridge',
        dag=dag,
    )

    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='env-monitoring-saver:latest',
        command=[
            'python', 'save.py',
            '--input', '/data/column_extended_2.json',
            '--output', '/data/enriched_data_2.csv'
        ],
        volumes={'/local/workspace': {'bind': '/data', 'mode': 'rw'}},
        environment={},
        network_mode='bridge',
        dag=dag,
    )

    load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> classify_land_use >> fetch_population_density >> calculate_risk_score >> save_environmental_dataset