from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.docker_operator import DockerOperator
from airflow.sensors.filesystem import FileSensor
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='environmental_monitoring_network_v1',
    default_args=default_args,
    description='Enrich station data with geocoding, weather, land-use, and demographic context',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['environmental_monitoring'],
) as dag:

    # File sensors for input dependencies
    stations_file_sensor = FileSensor(
        task_id='check_stations_csv_exists',
        filepath='stations.csv',
        mode='poke',
        poke_interval=30,
        timeout=300,
    )

    # Task 1: load_and_modify_stations
    load_and_modify_stations = DockerOperator(
        task_id='load_and_modify_stations',
        image='data_processing_image',  # Placeholder - replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
            import pandas as pd, json, sys;
            df = pd.read_csv("stations.csv");
            df["dataset_id"] = 2;
            df["table_name"] = "JOT_";
            with open("table_data_2.json", "w") as f:
                json.dump(df.to_dict(orient="records"), f);
            '''
        ],
        environment={
            'DATASET_ID': '2',
            'DATE_COLUMN': 'installation_date',
            'TABLE_NAME': 'JOT_'
        },
        mounts=[
            {
                'source': os.path.join(os.getcwd(), 'data'),
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        retries=1,
    )

    # Task 2: geocode_stations
    geocode_stations = DockerOperator(
        task_id='geocode_stations',
        image='geocoding_image',  # Placeholder - replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
            import json, requests, sys;
            with open("table_data_2.json", "r") as f:
                data = json.load(f);
            # Simulate geocoding API call
            for record in data:
                record["geocoded"] = True;
            with open("reconciled_table_2.json", "w") as f:
                json.dump(data, f);
            '''
        ],
        environment={
            'COLUMN_NAME': 'location',
            'RECONCILIATOR_ID': 'geocodingHere',
            'DATASET_ID': '2',
            'HERE_API_KEY': Variable.get('here_api_key', default_var='')
        },
        mounts=[
            {
                'source': os.path.join(os.getcwd(), 'data'),
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        retries=1,
    )

    # Task 3: fetch_historical_weather
    fetch_historical_weather = DockerOperator(
        task_id='fetch_historical_weather',
        image='weather_api_image',  # Placeholder - replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
            import json, requests, sys;
            with open("reconciled_table_2.json", "r") as f:
                data = json.load(f);
            # Simulate weather API call
            for record in data:
                record["weather_data"] = {"temp": 20, "humidity": 60};
            with open("open_meteo_2.json", "w") as f:
                json.dump(data, f);
            '''
        ],
        environment={
            'OPENMETEO_API_KEY': Variable.get('openmeteo_api_key', default_var='')
        },
        mounts=[
            {
                'source': os.path.join(os.getcwd(), 'data'),
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        retries=1,
    )

    # Task 4: classify_land_use
    classify_land_use = DockerOperator(
        task_id='classify_land_use',
        image='land_use_image',  # Placeholder - replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
            import json, requests, sys;
            with open("open_meteo_2.json", "r") as f:
                data = json.load(f);
            # Simulate land use classification
            for record in data:
                record["land_use"] = "urban";
            with open("land_use_2.json", "w") as f:
                json.dump(data, f);
            '''
        ],
        environment={
            'GEOAPIFY_API_KEY': Variable.get('geoapify_api_key', default_var='')
        },
        mounts=[
            {
                'source': os.path.join(os.getcwd(), 'data'),
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        retries=1,
    )

    # Task 5: fetch_population_density
    fetch_population_density = DockerOperator(
        task_id='fetch_population_density',
        image='population_density_image',  # Placeholder - replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
            import json, requests, sys;
            with open("land_use_2.json", "r") as f:
                data = json.load(f);
            # Simulate population density API call
            for record in data:
                record["population_density"] = 1000;
            with open("pop_density_2.json", "w") as f:
                json.dump(data, f);
            '''
        ],
        environment={
            'WORLDPOP_API_KEY': Variable.get('worldpop_api_key', default_var='')
        },
        mounts=[
            {
                'source': os.path.join(os.getcwd(), 'data'),
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        retries=1,
    )

    # Task 6: calculate_risk_score
    calculate_risk_score = DockerOperator(
        task_id='calculate_risk_score',
        image='risk_scoring_image',  # Placeholder - replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
            import json, sys;
            with open("pop_density_2.json", "r") as f:
                data = json.load(f);
            # Simulate risk score calculation
            for record in data:
                record["risk_score"] = 0.75;
            with open("column_extended_2.json", "w") as f:
                json.dump(data, f);
            '''
        ],
        mounts=[
            {
                'source': os.path.join(os.getcwd(), 'data'),
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        retries=1,
    )

    # Task 7: save_environmental_dataset
    save_environmental_dataset = DockerOperator(
        task_id='save_environmental_dataset',
        image='data_export_image',  # Placeholder - replace with actual image
        api_version='auto',
        auto_remove=True,
        command=[
            'python', '-c',
            '''
            import json, pandas as pd, sys;
            with open("column_extended_2.json", "r") as f:
                data = json.load(f);
            df = pd.DataFrame(data);
            df.to_csv("enriched_data_2.csv", index=False);
            '''
        ],
        mounts=[
            {
                'source': os.path.join(os.getcwd(), 'data'),
                'target': '/data',
                'type': 'bind'
            }
        ],
        network_mode='bridge',
        retries=1,
    )

    # Set up dependencies
    stations_file_sensor >> load_and_modify_stations
    load_and_modify_stations >> geocode_stations
    geocode_stations >> fetch_historical_weather
    fetch_historical_weather >> classify_land_use
    classify_land_use >> fetch_population_density
    fetch_population_density >> calculate_risk_score
    calculate_risk_score >> save_environmental_dataset