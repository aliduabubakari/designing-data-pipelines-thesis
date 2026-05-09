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
}

def extract_nuclear_data(**kwargs):
    with open('dags/data/ingestion/nuclear_plants.json', 'r') as f:
        data = json.load(f)
    # Extract CSV URL and download (simplified example)
    csv_url = data['resources'][0]['url']
    os.system(f'curl -o dags/data/ingestion/nuclear.csv {csv_url}')

def extract_thermal_data(**kwargs):
    with open('dags/data/ingestion/thermal_plants.json', 'r') as f:
        data = json.load(f)
    csv_url = data['resources'][0]['url']
    os.system(f'curl -o dags/data/ingestion/thermal_plants_.csv {csv_url}')

def get_death_resource_list(**kwargs):
    import requests
    url = 'https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5'
    response = requests.get(url)
    data = response.json()
    with open('dags/data/ingestion/death_resources.json', 'w') as f:
        json.dump(data, f)

def get_death_resources(**kwargs):
    import requests
    with open('dags/data/ingestion/death_resources.json', 'r') as f:
        data = json.load(f)
    max_resource = 5
    for resource in data['resources'][:max_resource]:
        file_url = resource['url']
        file_name = f"dags/data/ingestion/death_{resource['id']}.txt"
        response = requests.get(file_url)
        with open(file_name, 'wb') as f:
            f.write(response.content)

def import_nuclear_clean_data(**kwargs):
    # Placeholder for data cleaning logic
    pass

def import_thermal_clean_data(**kwargs):
    # Placeholder for data cleaning logic
    pass

def load_data_from_ingestion(**kwargs):
    # Placeholder for loading death data to Redis
    pass

def cleanse_death_data(**kwargs):
    # Placeholder for cleansing death data and generating SQL
    pass

def death_emptiness_check(**kwargs):
    # Check if SQL file is empty and branch accordingly
    sql_file = 'dags/sql/tmp/death_insert.sql'
    if os.path.exists(sql_file) and os.path.getsize(sql_file) > 0:
        return 'staging_pipeline.store_deaths_in_postgres'
    else:
        return 'staging_pipeline.staging_end'

def clean_tmp_death_files(**kwargs):
    # Placeholder for cleaning temporary files
    pass

def create_plant_persist_sql_query(**kwargs):
    # Placeholder for generating plant SQL insert
    pass

with DAG(
    'global_dag',
    default_args=default_args,
    description='Government Data Integration Pipeline',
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

    get_city_code_geo = BashOperator(
        task_id='ingestion_pipeline.get_city_code_geo',
        bash_command='curl -o dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv',
    )

    get_nuclear_json = BashOperator(
        task_id='ingestion_pipeline.get_nuclear_json',
        bash_command='curl -o dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/',
    )

    get_nuclear_data = PythonOperator(
        task_id='ingestion_pipeline.get_nuclear_data',
        python_callable=extract_nuclear_data,
    )

    get_death_resource_list_op = PythonOperator(
        task_id='ingestion_pipeline.get_death_resource_list',
        python_callable=get_death_resource_list,
    )

    get_death_resources_op = PythonOperator(
        task_id='ingestion_pipeline.get_death_resources',
        python_callable=get_death_resources,
    )

    get_thermal_json = BashOperator(
        task_id='ingestion_pipeline.get_thermal_json',
        bash_command='curl -o dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/',
    )

    get_thermal_data = PythonOperator(
        task_id='ingestion_pipeline.get_thermal_data',
        python_callable=extract_thermal_data,
    )

    # Staging Pipeline Tasks
    staging_start = EmptyOperator(task_id='staging_pipeline.start')
    staging_end = EmptyOperator(task_id='staging_pipeline.staging_end')

    import_nuclear_clean_data_op = PythonOperator(
        task_id='staging_pipeline.import_nuclear_clean_data',
        python_callable=import_nuclear_clean_data,
    )

    import_thermal_clean_data_op = PythonOperator(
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

    load_data_from_ingestion_op = PythonOperator(
        task_id='staging_pipeline.load_data_from_ingestion',
        python_callable=load_data_from_ingestion,
    )

    cleanse_death_data_op = PythonOperator(
        task_id='staging_pipeline.cleanse_death_data',
        python_callable=cleanse_death_data,
    )

    death_emptiness_check_op = BranchPythonOperator(
        task_id='staging_pipeline.death_emptiness_check',
        python_callable=death_emptiness_check,
    )

    store_deaths_in_postgres = SQLExecuteQueryOperator(
        task_id='staging_pipeline.store_deaths_in_postgres',
        conn_id='postgres_default',
        sql='dags/sql/tmp/death_insert.sql',
    )

    clean_tmp_death_files_op = PythonOperator(
        task_id='staging_pipeline.clean_tmp_death_files',
        python_callable=clean_tmp_death_files,
    )

    create_plant_persist_sql_query_op = PythonOperator(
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
    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list_op, get_thermal_json]
    get_nuclear_json >> get_nuclear_data
    get_death_resource_list_op >> get_death_resources_op
    get_thermal_json >> get_thermal_data
    [get_nuclear_data, get_death_resources_op, get_thermal_data, get_city_code_geo] >> ingestion_end
    ingestion_end >> staging_start
    staging_start >> [import_nuclear_clean_data_op, import_thermal_clean_data_op, create_power_plants_table, create_death_table]
    import_nuclear_clean_data_op >> import_thermal_clean_data_op
    import_thermal_clean_data_op >> create_power_plants_table
    create_power_plants_table >> create_plant_persist_sql_query_op
    create_plant_persist_sql_query_op >> store_plants_in_postgres
    create_death_table >> load_data_from_ingestion_op
    load_data_from_ingestion_op >> cleanse_death_data_op
    cleanse_death_data_op >> death_emptiness_check_op
    death_emptiness_check_op >> [store_deaths_in_postgres, staging_end]
    store_deaths_in_postgres >> clean_tmp_death_files_op
    clean_tmp_death_files_op >> staging_end
    [store_plants_in_postgres, staging_end] >> end_global