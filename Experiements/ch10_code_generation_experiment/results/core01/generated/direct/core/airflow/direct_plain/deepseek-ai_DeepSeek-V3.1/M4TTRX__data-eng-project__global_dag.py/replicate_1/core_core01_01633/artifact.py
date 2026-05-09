import json
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.sensors.filesystem import FileSensor
from airflow.providers.redis.hooks.redis import RedisHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
    'email_on_failure': False,
    'email_on_retry': False,
}

def download_city_geo_loc():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'wb') as f:
        f.write(response.content)

def get_nuclear_data():
    import json
    input_path = "dags/data/ingestion/nuclear_plants.json"
    output_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_path, 'r') as f:
        data = json.load(f)
    # Extract CSV URL from metadata (assumed structure)
    csv_url = data['resources'][0]['url']  # Adjust index as needed
    response = requests.get(csv_url)
    response.raise_for_status()
    with open(output_path, 'wb') as f:
        f.write(response.content)

def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()
    with open(output_path, 'w') as f:
        json.dump(data, f)

def get_death_resources():
    import json
    input_path = "dags/data/ingestion/death_resources.json"
    output_dir = "dags/data/ingestion/"
    os.makedirs(output_dir, exist_ok=True)
    with open(input_path, 'r') as f:
        data = json.load(f)
    max_resource = 5
    resources = data['resources'][:max_resource]
    for idx, resource in enumerate(resources):
        url = resource['url']
        response = requests.get(url)
        response.raise_for_status()
        output_path = os.path.join(output_dir, f"death_{idx}.txt")
        with open(output_path, 'wb') as f:
            f.write(response.content)

def get_thermal_data():
    import json
    input_path = "dags/data/ingestion/thermal_plants.json"
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_path, 'r') as f:
        data = json.load(f)
    # Extract CSV URL from metadata (assumed structure)
    csv_url = data['resources'][0]['url']  # Adjust index as needed
    response = requests.get(csv_url)
    response.raise_for_status()
    with open(output_path, 'wb') as f:
        f.write(response.content)

def import_nuclear_clean_data():
    # Placeholder for cleaning nuclear data
    input_path = "dags/data/ingestion/nuclear.csv"
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    # Implement cleaning logic here
    with open(input_path, 'r') as f_in, open(output_path, 'w') as f_out:
        f_out.write(f_in.read())

def import_thermal_clean_data():
    # Placeholder for cleaning thermal data
    input_path = "dags/data/ingestion/thermal_plants_.csv"
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    # Implement cleaning logic here
    with open(input_path, 'r') as f_in, open(output_path, 'w') as f_out:
        f_out.write(f_in.read())

def load_data_from_ingestion():
    import glob
    redis_hook = RedisHook(redis_conn_id='redis_default')
    client = redis_hook.get_conn()
    files = glob.glob("dags/data/ingestion/death_*.txt")
    for file_path in files:
        with open(file_path, 'r') as f:
            content = f.read()
        client.rpush('death_raw', content)
        client.sadd('imported_death_files', file_path)

def cleanse_death_data():
    import pandas as pd
    redis_hook = RedisHook(redis_conn_id='redis_default')
    client = redis_hook.get_conn()
    city_geo_path = "dags/data/ingestion/city_geo_loc.csv"
    output_sql_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_sql_path), exist_ok=True)
    
    # Fetch raw death data from Redis
    death_data = client.lrange('death_raw', 0, -1)
    # Implement cleansing and SQL generation logic here
    with open(output_sql_path, 'w') as f:
        f.write("-- Generated SQL for death data insertion\n")

def death_emptiness_check():
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return 'staging_pipeline.store_deaths_in_postgres'
    else:
        return 'staging_pipeline.staging_end'

def clean_tmp_death_files():
    redis_hook = RedisHook(redis_conn_id='redis_default')
    client = redis_hook.get_conn()
    client.delete('death_raw')
    client.delete('imported_death_files')
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path):
        os.remove(sql_path)

def create_plant_persist_sql_query():
    nuclear_path = "dags/data/staging/nuclear_clean_datas.csv"
    thermal_path = "dags/data/staging/thermal_plants_clean.csv"
    output_sql_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_sql_path), exist_ok=True)
    # Implement SQL generation logic here
    with open(output_sql_path, 'w') as f:
        f.write("-- Generated SQL for plant data insertion\n")

with DAG(
    'global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['government_data'],
) as dag:

    start_global = EmptyOperator(task_id='start_global')
    end_global = EmptyOperator(task_id='end_global')

    # Ingestion Pipeline Tasks
    ingestion_start = EmptyOperator(task_id='ingestion_pipeline.start')
    ingestion_end = EmptyOperator(task_id='ingestion_pipeline.end')

    get_city_code_geo = PythonOperator(
        task_id='ingestion_pipeline.get_city_code_geo',
        python_callable=download_city_geo_loc,
    )

    get_nuclear_json = BashOperator(
        task_id='ingestion_pipeline.get_nuclear_json',
        bash_command='curl -o dags/data/ingestion/nuclear_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"',
    )

    get_nuclear_data = PythonOperator(
        task_id='ingestion_pipeline.get_nuclear_data',
        python_callable=get_nuclear_data,
    )

    get_death_resource_list = PythonOperator(
        task_id='ingestion_pipeline.get_death_resource_list',
        python_callable=get_death_resource_list,
    )

    get_death_resources = PythonOperator(
        task_id='ingestion_pipeline.get_death_resources',
        python_callable=get_death_resources,
    )

    get_thermal_json = BashOperator(
        task_id='ingestion_pipeline.get_thermal_json',
        bash_command='curl -o dags/data/ingestion/thermal_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"',
    )

    get_thermal_data = PythonOperator(
        task_id='ingestion_pipeline.get_thermal_data',
        python_callable=get_thermal_data,
    )

    # Staging Pipeline Tasks
    staging_start = EmptyOperator(task_id='staging_pipeline.start')
    staging_end = EmptyOperator(task_id='staging_pipeline.staging_end')

    import_nuclear_clean_data = PythonOperator(
        task_id='staging_pipeline.import_nuclear_clean_data',
        python_callable=import_nuclear_clean_data,
    )

    import_thermal_clean_data = PythonOperator(
        task_id='staging_pipeline.import_thermal_clean_data',
        python_callable=import_thermal_clean_data,
    )

    create_power_plants_table = SQLExecuteQueryOperator(
        task_id='staging_pipeline.create_power_plants_table',
        conn_id='postgres_default',
        sql='dags/sql/create_power_plant_table.sql',
    )

    create_death_table = SQLExecuteQueryOperator(
        task_id='staging_pipeline.create_death_table',
        conn_id='postgres_default',
        sql='dags/sql/create_death_table.sql',
    )

    load_data_from_ingestion = PythonOperator(
        task_id='staging_pipeline.load_data_from_ingestion',
        python_callable=load_data_from_ingestion,
    )

    cleanse_death_data = PythonOperator(
        task_id='staging_pipeline.cleanse_death_data',
        python_callable=cleanse_death_data,
    )

    death_emptiness_check = BranchPythonOperator(
        task_id='staging_pipeline.death_emptiness_check',
        python_callable=death_emptiness_check,
    )

    store_deaths_in_postgres = SQLExecuteQueryOperator(
        task_id='staging_pipeline.store_deaths_in_postgres',
        conn_id='postgres_default',
        sql='dags/sql/tmp/death_insert.sql',
    )

    clean_tmp_death_files = PythonOperator(
        task_id='staging_pipeline.clean_tmp_death_files',
        python_callable=clean_tmp_death_files,
    )

    create_plant_persist_sql_query = PythonOperator(
        task_id='staging_pipeline.create_plant_persist_sql_query',
        python_callable=create_plant_persist_sql_query,
    )

    store_plants_in_postgres = SQLExecuteQueryOperator(
        task_id='staging_pipeline.store_plants_in_postgres',
        conn_id='postgres_default',
        sql='dags/sql/tmp/plant_insert.sql',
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
    create_death_table >> load_data_from_ingestion
    load_data_from_ingestion >> cleanse_death_data
    cleanse_death_data >> death_emptiness_check
    death_emptiness_check >> [store_deaths_in_postgres, staging_end]
    store_deaths_in_postgres >> clean_tmp_death_files
    clean_tmp_death_files >> staging_end
    create_power_plants_table >> create_plant_persist_sql_query
    create_plant_persist_sql_query >> store_plants_in_postgres
    store_plants_in_postgres >> staging_end

    staging_end >> end_global