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
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.redis.hooks.redis import RedisHook
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
    'catchup': False
}

def extract_nuclear_data(**kwargs):
    with open('dags/data/ingestion/nuclear_plants.json', 'r') as f:
        data = json.load(f)
    # Extract CSV URL and download (simplified example)
    csv_url = data['resources'][0]['url']  # Assumes first resource is CSV
    os.system(f'curl -o dags/data/ingestion/nuclear.csv {csv_url}')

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
    resources = data['resources'][:max_resource]
    for idx, resource in enumerate(resources):
        url = resource['url']
        response = requests.get(url)
        with open(f'dags/data/ingestion/death_{idx}.txt', 'wb') as f:
            f.write(response.content)

def extract_thermal_data(**kwargs):
    with open('dags/data/ingestion/thermal_plants.json', 'r') as f:
        data = json.load(f)
    csv_url = data['resources'][0]['url']
    os.system(f'curl -o dags/data/ingestion/thermal_plants_.csv {csv_url}')

def import_nuclear_clean_data(**kwargs):
    # Placeholder for data cleaning logic
    import pandas as pd
    df = pd.read_csv('dags/data/ingestion/nuclear.csv')
    # Perform cleaning operations
    df.to_csv('dags/data/staging/nuclear_clean_datas.csv', index=False)

def import_thermal_clean_data(**kwargs):
    import pandas as pd
    df = pd.read_csv('dags/data/ingestion/thermal_plants_.csv')
    # Perform cleaning operations
    df.to_csv('dags/data/staging/thermal_plants_clean.csv', index=False)

def load_data_from_ingestion(**kwargs):
    import redis
    r = redis.Redis(host='redis', port=6379, db=0)
    files = [f for f in os.listdir('dags/data/ingestion') if f.startswith('death_') and f.endswith('.txt')]
    for file in files:
        with open(f'dags/data/ingestion/{file}', 'r') as f:
            content = f.read()
        r.rpush('death_raw', content)
        r.sadd('imported_death_files', file)

def cleanse_death_data(**kwargs):
    import redis
    import pandas as pd
    r = redis.Redis(host='redis', port=6379, db=0)
    geo_df = pd.read_csv('dags/data/ingestion/city_geo_loc.csv')
    death_data = r.lrange('death_raw', 0, -1)
    # Process death data with geo lookup and generate SQL
    with open('dags/sql/tmp/death_insert.sql', 'w') as f:
        f.write("INSERT INTO deaths (...) VALUES (...);\n")  # Simplified

def death_emptiness_check(**kwargs):
    with open('dags/sql/tmp/death_insert.sql', 'r') as f:
        content = f.read().strip()
    if content:
        return 'staging_pipeline.store_deaths_in_postgres'
    else:
        return 'staging_pipeline.staging_end'

def clean_tmp_death_files(**kwargs):
    import redis
    r = redis.Redis(host='redis', port=6379, db=0)
    r.delete('death_raw')
    r.delete('imported_death_files')
    if os.path.exists('dags/sql/tmp/death_insert.sql'):
        os.remove('dags/sql/tmp/death_insert.sql')

def create_plant_persist_sql_query(**kwargs):
    import pandas as pd
    nuclear_df = pd.read_csv('dags/data/staging/nuclear_clean_datas.csv')
    thermal_df = pd.read_csv('dags/data/staging/thermal_plants_clean.csv')
    combined_df = pd.concat([nuclear_df, thermal_df])
    with open('dags/sql/tmp/plant_insert.sql', 'w') as f:
        for _, row in combined_df.iterrows():
            f.write(f"INSERT INTO power_plants (...) VALUES (...);\n")  # Simplified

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
        bash_command='curl -o dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv'
    )

    get_nuclear_json = BashOperator(
        task_id='ingestion_pipeline.get_nuclear_json',
        bash_command='curl -o dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/'
    )

    get_nuclear_data = PythonOperator(
        task_id='ingestion_pipeline.get_nuclear_data',
        python_callable=extract_nuclear_data
    )

    get_death_resource_list = PythonOperator(
        task_id='ingestion_pipeline.get_death_resource_list',
        python_callable=get_death_resource_list
    )

    get_death_resources = PythonOperator(
        task_id='ingestion_pipeline.get_death_resources',
        python_callable=get_death_resources
    )

    get_thermal_json = BashOperator(
        task_id='ingestion_pipeline.get_thermal_json',
        bash_command='curl -o dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/'
    )

    get_thermal_data = PythonOperator(
        task_id='ingestion_pipeline.get_thermal_data',
        python_callable=extract_thermal_data
    )

    # Staging Pipeline Tasks
    staging_start = EmptyOperator(task_id='staging_pipeline.start')
    staging_end = EmptyOperator(task_id='staging_pipeline.staging_end')

    import_nuclear_clean_data = PythonOperator(
        task_id='staging_pipeline.import_nuclear_clean_data',
        python_callable=import_nuclear_clean_data
    )

    import_thermal_clean_data = PythonOperator(
        task_id='staging_pipeline.import_thermal_clean_data',
        python_callable=import_thermal_clean_data
    )

    create_power_plants_table = PostgresOperator(
        task_id='staging_pipeline.create_power_plants_table',
        sql='dags/sql/create_power_plant_table.sql',
        postgres_conn_id='postgres_default'
    )

    create_death_table = PostgresOperator(
        task_id='staging_pipeline.create_death_table',
        sql='dags/sql/create_death_table.sql',
        postgres_conn_id='postgres_default'
    )

    load_data_from_ingestion = PythonOperator(
        task_id='staging_pipeline.load_data_from_ingestion',
        python_callable=load_data_from_ingestion
    )

    cleanse_death_data = PythonOperator(
        task_id='staging_pipeline.cleanse_death_data',
        python_callable=cleanse_death_data
    )

    death_emptiness_check = BranchPythonOperator(
        task_id='staging_pipeline.death_emptiness_check',
        python_callable=death_emptiness_check
    )

    store_deaths_in_postgres = PostgresOperator(
        task_id='staging_pipeline.store_deaths_in_postgres',
        sql='dags/sql/tmp/death_insert.sql',
        postgres_conn_id='postgres_default'
    )

    clean_tmp_death_files = PythonOperator(
        task_id='staging_pipeline.clean_tmp_death_files',
        python_callable=clean_tmp_death_files,
        trigger_rule=TriggerRule.ONE_SUCCESS
    )

    create_plant_persist_sql_query = PythonOperator(
        task_id='staging_pipeline.create_plant_persist_sql_query',
        python_callable=create_plant_persist_sql_query
    )

    store_plants_in_postgres = PostgresOperator(
        task_id='staging_pipeline.store_plants_in_postgres',
        sql='dags/sql/tmp/plant_insert.sql',
        postgres_conn_id='postgres_default'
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
    death_emptiness_check >> [store_deaths_in_postgres, staging_end]
    store_deaths_in_postgres >> clean_tmp_death_files
    clean_tmp_death_files >> staging_end

    staging_end >> end_global