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
    schedule_interval=None,
    catchup=False,
    tags=['environmental_monitoring', 'batch'],
) as dag:

    # Common configuration for Docker containers
    # Since specific images are not provided, placeholders are used.
    # Mounts are assumed to be a shared workspace for the data artifacts.
    DOCKER_WORKSPACE = '/opt/airflow/data'
    DOCKER_NETWORK = 'airflow_default'

    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='env-monitor/load-stations:latest',
        command='python process.py --dataset_id 2 --date_column installation_date --table_name JOT_',
        environment={
            'INPUT_FILE': f'{DOCKER_WORKSPACE}/stations.csv',
            'OUTPUT_FILE': f'{DOCKER_WORKSPACE}/table_data_2.json'
        },
        mounts=[f'{DOCKER_WORKSPACE}:{DOCKER_WORKSPACE}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True
    )

    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='env-monitor/geocode-stations:latest',
        command='python geocode.py --column_name location --reconciliator_id geocodingHere --dataset_id 2',
        environment={
            'INPUT_FILE': f'{DOCKER_WORKSPACE}/table_data_2.json',
            'OUTPUT_FILE': f'{DOCKER_WORKSPACE}/reconciled_table_2.json'
        },
        mounts=[f'{DOCKER_WORKSPACE}:{DOCKER_WORKSPACE}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True
    )

    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='env-monitor/fetch-weather:latest',
        command='python weather.py',
        environment={
            'INPUT_FILE': f'{DOCKER_WORKSPACE}/reconciled_table_2.json',
            'OUTPUT_FILE': f'{DOCKER_WORKSPACE}/open_meteo_2.json'
        },
        mounts=[f'{DOCKER_WORKSPACE}:{DOCKER_WORKSPACE}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True
    )

    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='env-monitor/classify-landuse:latest',
        command='python landuse.py',
        environment={
            'INPUT_FILE': f'{DOCKER_WORKSPACE}/open_meteo_2.json',
            'OUTPUT_FILE': f'{DOCKER_WORKSPACE}/land_use_2.json'
        },
        mounts=[f'{DOCKER_WORKSPACE}:{DOCKER_WORKSPACE}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True
    )

    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='env-monitor/fetch-population:latest',
        command='python population.py',
        environment={
            'INPUT_FILE': f'{DOCKER_WORKSPACE}/land_use_2.json',
            'OUTPUT_FILE': f'{DOCKER_WORKSPACE}/pop_density_2.json'
        },
        mounts=[f'{DOCKER_WORKSPACE}:{DOCKER_WORKSPACE}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True
    )

    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='env-monitor/calculate-risk:latest',
        command='python risk_score.py',
        environment={
            'INPUT_FILE': f'{DOCKER_WORKSPACE}/pop_density_2.json',
            'OUTPUT_FILE': f'{DOCKER_WORKSPACE}/column_extended_2.json'
        },
        mounts=[f'{DOCKER_WORKSPACE}:{DOCKER_WORKSPACE}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True
    )

    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='env-monitor/save-dataset:latest',
        command='python save.py',
        environment={
            'INPUT_FILE': f'{DOCKER_WORKSPACE}/column_extended_2.json',
            'OUTPUT_FILE': f'{DOCKER_WORKSPACE}/enriched_data_2.csv'
        },
        mounts=[f'{DOCKER_WORKSPACE}:{DOCKER_WORKSPACE}'],
        network_mode=DOCKER_NETWORK,
        auto_remove=True
    )

    # Define the linear dependency chain
    load_and_modify_stations >> geocode_stations >> fetch_historical_weather >> \
    classify_land_use >> fetch_population_density >> calculate_risk_score >> \
    save_environmental_dataset