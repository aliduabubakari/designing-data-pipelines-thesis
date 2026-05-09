from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.branch import BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.models import Variable
import os
import json
import requests
import csv
import redis

# Default args
default_args = {
    'owner': 'data-eng',
    'retries': 1,
    'retry_delay': 10,
}

# DAG definition
dag = DAG(
    dag_id='global_dag',
    default_args=default_args,
    description='Government Data Integration Pipeline',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=['government_data', 'staged_etl'],
)

# Helper paths
INGESTION_DIR = os.path.join(os.path.dirname(__file__), 'data', 'ingestion')
STAGING_DIR = os.path.join(os.path.dirname(__file__), 'data', 'staging')
SQL_TMP_DIR = os.path.join(os.path.dirname(__file__), 'sql', 'tmp')
SQL_DIR = os.path.join(os.path.dirname(__file__), 'sql')

os.makedirs(INGESTION_DIR, exist_ok=True)
os.makedirs(STAGING_DIR, exist_ok=True)
os.makedirs(SQL_TMP_DIR, exist_ok=True)

# Top-level markers
start_global = BashOperator(
    task_id='start_global',
    bash_command='echo "Starting global pipeline"',
    dag=dag,
)

end_global = BashOperator(
    task_id='end_global',
    bash_command='echo "Ending global pipeline"',
    dag=dag,
)

# Ingestion pipeline start/end
ingestion_start = BashOperator(
    task_id='ingestion_pipeline_start',
    bash_command='echo "Starting ingestion pipeline"',
    dag=dag,
)

ingestion_end = BashOperator(
    task_id='ingestion_pipeline_end',
    bash_command='echo "Ending ingestion pipeline"',
    dag=dag,
)

# Staging pipeline start/end
staging_start = BashOperator(
    task_id='staging_pipeline_start',
    bash_command='echo "Starting staging pipeline"',
    dag=dag,
)

staging_end = BashOperator(
    task_id='staging_pipeline_end',
    bash_command='echo "Ending staging pipeline"',
    dag=dag,
)

# Ingestion tasks
def download_city_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = os.path.join(INGESTION_DIR, "city_geo_loc.csv")
    response = requests.get(url)
    with open(output_path, 'wb') as f:
        f.write(response.content)

get_city_code_geo = PythonOperator(
    task_id='ingestion_pipeline_get_city_code_geo',
    python_callable=download_city_geo,
    dag=dag,
)

get_nuclear_json = BashOperator(
    task_id='ingestion_pipeline_get_nuclear_json',
    bash_command='curl -s "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/" -o ' + os.path.join(INGESTION_DIR, "nuclear_plants.json"),
    dag=dag,
)

def extract_nuclear_data():
    json_path = os.path.join(INGESTION_DIR, "nuclear_plants.json")
    csv_path = os.path.join(INGESTION_DIR, "nuclear.csv")
    with open(json_path, 'r') as f:
        data = json.load(f)
    # Assume first resource is the CSV
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource['url']
            break
    if csv_url:
        response = requests.get(csv_url)
        with open(csv_path, 'wb') as f:
            f.write(response.content)
    else:
        with open(csv_path, 'w') as f:
            f.write("")

get_nuclear_data = PythonOperator(
    task_id='ingestion_pipeline_get_nuclear_data',
    python_callable=extract_nuclear_data,
    dag=dag,
)

def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = os.path.join(INGESTION_DIR, "death_resources.json")
    response = requests.get(url)
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)

get_death_resource_list = PythonOperator(
    task_id='ingestion_pipeline_get_death_resource_list',
    python_callable=get_death_resource_list,
    dag=dag,
)

def download_death_resources(**context):
    max_resource = 5
    json_path = os.path.join(INGESTION_DIR, "death_resources.json")
    with open(json_path, 'r') as f:
        data = json.load(f)
    resources = data.get('resources', [])
    count = 0
    for resource in resources:
        if count >= max_resource:
            break
        if resource.get('format', '').lower() == 'txt':
            url = resource['url']
            filename = f"death_{count}.txt"
            output_path = os.path.join(INGESTION_DIR, filename)
            response = requests.get(url)
            with open(output_path, 'wb') as f:
                f.write(response.content)
            count += 1

get_death_resources = PythonOperator(
    task_id='ingestion_pipeline_get_death_resources',
    python_callable=download_death_resources,
    dag=dag,
)

get_thermal_json = BashOperator(
    task_id='ingestion_pipeline_get_thermal_json',
    bash_command='curl -s "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/" -o ' + os.path.join(INGESTION_DIR, "thermal_plants.json"),
    dag=dag,
)

def extract_thermal_data():
    json_path = os.path.join(INGESTION_DIR, "thermal_plants.json")
    csv_path = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    with open(json_path, 'r') as f:
        data = json.load(f)
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource['url']
            break
    if csv_url:
        response = requests.get(csv_url)
        with open(csv_path, 'wb') as f:
            f.write(response.content)
    else:
        with open(csv_path, 'w') as f:
            f.write("")

get_thermal_data = PythonOperator(
    task_id='ingestion_pipeline_get_thermal_data',
    python_callable=extract_thermal_data,
    dag=dag,
)

# Staging tasks
def clean_nuclear_data():
    input_path = os.path.join(INGESTION_DIR, "nuclear.csv")
    output_path = os.path.join(STAGING_DIR, "nuclear_clean_datas.csv")
    if not os.path.exists(input_path):
        with open(output_path, 'w') as f:
            f.write("")
        return
    with open(input_path, 'r', encoding='utf-8', errors='ignore') as infile, \
         open(output_path, 'w', newline='', encoding='utf-8') as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        headers = next(reader, None)
        if headers:
            writer.writerow(headers)
        for row in reader:
            writer.writerow(row)

import_nuclear_clean_data = PythonOperator(
    task_id='staging_pipeline_import_nuclear_clean_data',
    python_callable=clean_nuclear_data,
    dag=dag,
)

def clean_thermal_data():
    input_path = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    output_path = os.path.join(STAGING_DIR, "thermal_plants_clean.csv")
    if not os.path.exists(input_path):
        with open(output_path, 'w') as f:
            f.write("")
        return
    with open(input_path, 'r', encoding='utf-8', errors='ignore') as infile, \
         open(output_path, 'w', newline='', encoding='utf-8') as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        headers = next(reader, None)
        if headers:
            writer.writerow(headers)
        for row in reader:
            writer.writerow(row)

import_thermal_clean_data = PythonOperator(
    task_id='staging_pipeline_import_thermal_clean_data',
    python_callable=clean_thermal_data,
    dag=dag,
)

create_power_plants_table = PostgresOperator(
    task_id='staging_pipeline_create_power_plants_table',
    postgres_conn_id='postgres_default',
    sql='create_power_plant_table.sql',
    dag=dag,
)

create_death_table = PostgresOperator(
    task_id='staging_pipeline_create_death_table',
    postgres_conn_id='postgres_default',
    sql='create_death_table.sql',
    dag=dag,
)

def load_death_data_to_redis():
    r = redis.Redis(host='redis', port=6379, db=0)
    death_files = [f for f in os.listdir(INGESTION_DIR) if f.startswith('death_') and f.endswith('.txt')]
    imported_files = set()
    for filename in death_files:
        file_path = os.path.join(INGESTION_DIR, filename)
        with open(file_path, 'r') as f:
            content = f.read()
        r.hset('death_raw', filename, content)
        imported_files.add(filename)
    r.sadd('imported_death_files', *imported_files)

load_data_from_ingestion = PythonOperator(
    task_id='staging_pipeline_load_data_from_ingestion',
    python_callable=load_death_data_to_redis,
    dag=dag,
)

def cleanse_death_data():
    r = redis.Redis(host='redis', port=6379, db=0)
    city_geo_path = os.path.join(INGESTION_DIR, "city_geo_loc.csv")
    city_map = {}
    if os.path.exists(city_geo_path):
        with open(city_geo_path, 'r', encoding='utf-8', errors='ignore') as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_map[row.get('Code_commune_INSEE', '')] = row.get('Nom_commune', '')
    death_keys = r.hkeys('death_raw')
    sql_path = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    with open(sql_path, 'w') as sql_file:
        for key in death_keys:
            content = r.hget('death_raw', key).decode('utf-8')
            # Simplified parsing - in reality, this would be more complex
            lines = content.strip().split('\n')
            for line in lines:
                parts = line.split('|')
                if len(parts) >= 3:
                    commune_code = parts[0]
                    name = parts[1]
                    date = parts[2]
                    commune_name = city_map.get(commune_code, '')
                    sql_file.write(f"INSERT INTO deaths (commune_code, commune_name, name, date) VALUES ('{commune_code}', '{commune_name}', '{name}', '{date}');\n")

cleanse_death_data = PythonOperator(
    task_id='staging_pipeline_cleanse_death_data',
    python_callable=cleanse_death_data,
    dag=dag,
)

def check_death_emptiness(**context):
    sql_path = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return 'staging_pipeline_store_deaths_in_postgres'
    else:
        return 'staging_pipeline_staging_end'

death_emptiness_check = BranchPythonOperator(
    task_id='staging_pipeline_death_emptiness_check',
    python_callable=check_death_emptiness,
    dag=dag,
)

store_deaths_in_postgres = PostgresOperator(
    task_id='staging_pipeline_store_deaths_in_postgres',
    postgres_conn_id='postgres_default',
    sql='tmp/death_insert.sql',
    dag=dag,
)

def clean_tmp_death_files():
    r = redis.Redis(host='redis', port=6379, db=0)
    r.delete('death_raw')
    r.delete('imported_death_files')
    sql_path = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    if os.path.exists(sql_path):
        os.remove(sql_path)

clean_tmp_death_files = PythonOperator(
    task_id='staging_pipeline_clean_tmp_death_files',
    python_callable=clean_tmp_death_files,
    dag=dag,
)

def create_plant_persist_sql():
    nuclear_path = os.path.join(STAGING_DIR, "nuclear_clean_datas.csv")
    thermal_path = os.path.join(STAGING_DIR, "thermal_plants_clean.csv")
    sql_path = os.path.join(SQL_TMP_DIR, "plant_insert.sql")
    with open(sql_path, 'w') as sql_file:
        # Nuclear plants
        if os.path.exists(nuclear_path):
            with open(nuclear_path, 'r', encoding='utf-8', errors='ignore') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    name = row.get('name', '').replace("'", "''")
                    type_plant = 'nuclear'
                    capacity = row.get('capacity', 0)
                    sql_file.write(f"INSERT INTO power_plants (name, type, capacity) VALUES ('{name}', '{type_plant}', {capacity});\n")
        # Thermal plants
        if os.path.exists(thermal_path):
            with open(thermal_path, 'r', encoding='utf-8', errors='ignore') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    name = row.get('name', '').replace("'", "''")
                    type_plant = 'thermal'
                    capacity = row.get('capacity', 0)
                    sql_file.write(f"INSERT INTO power_plants (name, type, capacity) VALUES ('{name}', '{type_plant}', {capacity});\n")

create_plant_persist_sql_query = PythonOperator(
    task_id='staging_pipeline_create_plant_persist_sql_query',
    python_callable=create_plant_persist_sql,
    dag=dag,
)

store_plants_in_postgres = PostgresOperator(
    task_id='staging_pipeline_store_plants_in_postgres',
    postgres_conn_id='postgres_default',
    sql='tmp/plant_insert.sql',
    dag=dag,
)

# Dependencies
start_global >> ingestion_start

ingestion_start >> [
    get_city_code_geo,
    get_nuclear_json,
    get_death_resource_list,
    get_thermal_json
]

get_nuclear_json >> get_nuclear_data
get_death_resource_list >> get_death_resources
get_thermal_json >> get_thermal_data

[
    get_city_code_geo,
    get_nuclear_data,
    get_death_resources,
    get_thermal_data
] >> ingestion_end

ingestion_end >> staging_start

staging_start >> [
    import_nuclear_clean_data,
    create_death_table
]

import_nuclear_clean_data >> import_thermal_clean_data
import_thermal_clean_data >> create_power_plants_table
create_power_plants_table >> create_plant_persist_sql_query
create_plant_persist_sql_query >> store_plants_in_postgres
store_plants_in_postgres >> staging_end

create_death_table >> load_data_from_ingestion
load_data_from_ingestion >> cleanse_death_data
cleanse_death_data >> death_emptiness_check

death_emptiness_check >> [store_deaths_in_postgres, staging_end]
store_deaths_in_postgres >> clean_tmp_death_files >> staging_end

staging_end >> end_global