import json
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.redis.sensors.redis_key import RedisKeySensor
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
    'catchup': False
}

def get_nuclear_data_callable(**kwargs):
    with open('dags/data/ingestion/nuclear_plants.json', 'r') as f:
        data = json.load(f)
    # Placeholder: Extract CSV data from JSON and save to nuclear.csv
    with open('dags/data/ingestion/nuclear.csv', 'w') as csv_file:
        csv_file.write("extracted_data")

def get_death_resource_list_callable(**kwargs):
    import requests
    response = requests.get('https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5')
    with open('dags/data/ingestion/death_resources.json', 'w') as f:
        json.dump(response.json(), f)

def get_death_resources_callable(**kwargs):
    import requests
    with open('dags/data/ingestion/death_resources.json', 'r') as f:
        resources = json.load(f)
    max_resource = 5
    for i, resource in enumerate(resources.get('resources', [])[:max_resource]):
        url = resource.get('url')
        response = requests.get(url)
        with open(f'dags/data/ingestion/death_{i}.txt', 'w') as f:
            f.write(response.text)

def get_thermal_data_callable(**kwargs):
    with open('dags/data/ingestion/thermal_plants.json', 'r') as f:
        data = json.load(f)
    # Placeholder: Extract CSV data from JSON and save to thermal_plants_.csv
    with open('dags/data/ingestion/thermal_plants_.csv', 'w') as csv_file:
        csv_file.write("extracted_data")

def import_nuclear_clean_data_callable(**kwargs):
    # Placeholder: Clean nuclear data
    with open('dags/data/staging/nuclear_clean_datas.csv', 'w') as f:
        f.write("cleaned_nuclear_data")

def import_thermal_clean_data_callable(**kwargs):
    # Placeholder: Clean thermal data
    with open('dags/data/staging/thermal_plants_clean.csv', 'w') as f:
        f.write("cleaned_thermal_data")

def load_data_from_ingestion_callable(**kwargs):
    import redis
    r = redis.Redis(host='redis', port=6379, db=0)
    # Placeholder: Load death files and track in Redis
    r.set('death_raw', 'loaded_data')
    r.set('imported_death_files', 'tracking_info')

def cleanse_death_data_callable(**kwargs):
    import redis
    import pandas as pd
    r = redis.Redis(host='redis', port=6379, db=0)
    raw_data = r.get('death_raw')
    geo_data = pd.read_csv('dags/data/ingestion/city_geo_loc.csv')
    # Placeholder: Process data and generate SQL
    with open('dags/sql/tmp/death_insert.sql', 'w') as f:
        f.write("INSERT INTO deaths VALUES (...);")

def death_emptiness_check_callable(**kwargs):
    with open('dags/sql/tmp/death_insert.sql', 'r') as f:
        content = f.read()
    if content.strip():
        return 'staging_pipeline.store_deaths_in_postgres'
    else:
        return 'staging_pipeline.clean_tmp_death_files'

def clean_tmp_death_files_callable(**kwargs):
    import redis
    r = redis.Redis(host='redis', port=6379, db=0)
    r.delete('death_raw')
    if os.path.exists('dags/sql/tmp/death_insert.sql'):
        os.remove('dags/sql/tmp/death_insert.sql')

def create_plant_persist_sql_query_callable(**kwargs):
    nuclear_data = open('dags/data/staging/nuclear_clean_datas.csv').read()
    thermal_data = open('dags/data/staging/thermal_plants_clean.csv').read()
    # Placeholder: Combine and generate SQL
    with open('dags/sql/tmp/plant_insert.sql', 'w') as f:
        f.write("INSERT INTO power_plants VALUES (...);")

with DAG(
    'global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
) as dag:

    start_global = EmptyOperator(task_id='start_global')
    end_global = EmptyOperator(task_id='end_global')

    # Ingestion Pipeline Tasks
    ingestion_start = EmptyOperator(task_id='ingestion_pipeline.start')
    ingestion_end = EmptyOperator(task_id='ingestion_pipeline.end')

    get_city_code_geo = BashOperator(
        task_id='ingestion_pipeline.get_city_code_geo',
        bash_command='curl -o dags/data/ingestion/city_geo_loc.csv "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"'
    )

    get_nuclear_json = BashOperator(
        task_id='ingestion_pipeline.get_nuclear_json',
        bash_command='curl -o dags/data/ingestion/nuclear_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"'
    )

    get_nuclear_data = PythonOperator(
        task_id='ingestion_pipeline.get_nuclear_data',
        python_callable=get_nuclear_data_callable
    )

    get_death_resource_list = PythonOperator(
        task_id='ingestion_pipeline.get_death_resource_list',
        python_callable=get_death_resource_list_callable
    )

    get_death_resources = PythonOperator(
        task_id='ingestion_pipeline.get_death_resources',
        python_callable=get_death_resources_callable
    )

    get_thermal_json = BashOperator(
        task_id='ingestion_pipeline.get_thermal_json',
        bash_command='curl -o dags/data/ingestion/thermal_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"'
    )

    get_thermal_data = PythonOperator(
        task_id='ingestion_pipeline.get_thermal_data',
        python_callable=get_thermal_data_callable
    )

    # Staging Pipeline Tasks
    staging_start = EmptyOperator(task_id='staging_pipeline.start')
    staging_end = EmptyOperator(task_id='staging_pipeline.staging_end')

    import_nuclear_clean_data = PythonOperator(
        task_id='staging_pipeline.import_nuclear_clean_data',
        python_callable=import_nuclear_clean_data_callable
    )

    import_thermal_clean_data = PythonOperator(
        task_id='staging_pipeline.import_thermal_clean_data',
        python_callable=import_thermal_clean_data_callable
    )

    create_power_plants_table = SQLExecuteQueryOperator(
        task_id='staging_pipeline.create_power_plants_table',
        conn_id='postgres_default',
        sql='dags/sql/create_power_plant_table.sql'
    )

    create_death_table = SQLExecuteQueryOperator(
        task_id='staging_pipeline.create_death_table',
        conn_id='postgres_default',
        sql='dags/sql/create_death_table.sql'
    )

    load_data_from_ingestion = PythonOperator(
        task_id='staging_pipeline.load_data_from_ingestion',
        python_callable=load_data_from_ingestion_callable
    )

    cleanse_death_data = PythonOperator(
        task_id='staging_pipeline.cleanse_death_data',
        python_callable=cleanse_death_data_callable
    )

    death_emptiness_check = BranchPythonOperator(
        task_id='staging_pipeline.death_emptiness_check',
        python_callable=death_emptiness_check_callable
    )

    store_deaths_in_postgres = SQLExecuteQueryOperator(
        task_id='staging_pipeline.store_deaths_in_postgres',
        conn_id='postgres_default',
        sql='dags/sql/tmp/death_insert.sql'
    )

    clean_tmp_death_files = PythonOperator(
        task_id='staging_pipeline.clean_tmp_death_files',
        python_callable=clean_tmp_death_files_callable,
        trigger_rule=TriggerRule.NONE_FAILED
    )

    create_plant_persist_sql_query = PythonOperator(
        task_id='staging_pipeline.create_plant_persist_sql_query',
        python_callable=create_plant_persist_sql_query_callable
    )

    store_plants_in_postgres = SQLExecuteQueryOperator(
        task_id='staging_pipeline.store_plants_in_postgres',
        conn_id='postgres_default',
        sql='dags/sql/tmp/plant_insert.sql'
    )

    # Define Dependencies
    start_global >> ingestion_start

    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
    get_nuclear_json >> get_nuclear_data
    get_death_resource_list >> get_death_resources
    get_thermal_json >> get_thermal_data
    [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end

    ingestion_end >> staging_start

    staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
    import_nuclear_clean_data >> import_thermal_clean_data
    import_thermal_clean_data >> create_power_plants_table
    create_power_plants_table >> create_plant_persist_sql_query
    create_plant_persist_sql_query >> store_plants_in_postgres
    store_plants_in_postgres >> staging_end

    create_death_table >> load_data_from_ingestion
    load_data_from_ingestion >> cleanse_death_data
    cleanse_death_data >> death_emptiness_check
    death_emptiness_check >> [store_deaths_in_postgres, clean_tmp_death_files]
    store_deaths_in_postgres >> clean_tmp_death_files
    clean_tmp_death_files >> staging_end

    staging_end >> end_global