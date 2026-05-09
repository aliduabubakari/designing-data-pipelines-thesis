import os
import json
import subprocess
import requests
from dagster import op, job, graph, In, Out, Nothing, DynamicOut, DynamicOutput, OpExecutionContext
from dagster._utils import file_relative_path

# Minimal resource/config stubs
POSTGRES_CONNECTION_STRING = "postgresql://user:password@localhost:5432/postgres"
REDIS_CONNECTION = {"host": "redis", "port": 6379}

# Helper functions for operations
def download_file(url, output_path):
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'wb') as f:
        f.write(response.content)

def extract_csv_from_json(json_path, output_path):
    with open(json_path, 'r') as f:
        data = json.load(f)
    # Simplified extraction logic
    csv_url = data.get('resources', [{}])[0].get('url', '')
    if csv_url:
        download_file(csv_url, output_path)

def download_death_resources(resource_list_path, max_resources=5):
    with open(resource_list_path, 'r') as f:
        data = json.load(f)
    resources = data.get('resources', [])[:max_resources]
    for i, resource in enumerate(resources):
        url = resource.get('url', '')
        if url:
            output_path = f"dags/data/ingestion/death_{i}.txt"
            download_file(url, output_path)

def clean_nuclear_data(input_path, output_path):
    # Simplified cleaning logic
    with open(input_path, 'r') as f_in, open(output_path, 'w') as f_out:
        f_out.write(f_in.read())

def clean_thermal_data(input_path, output_path):
    # Simplified cleaning logic
    with open(input_path, 'r') as f_in, open(output_path, 'w') as f_out:
        f_out.write(f_in.read())

def load_death_data_to_redis(death_files_pattern):
    # Simplified Redis loading
    import redis
    r = redis.Redis(**REDIS_CONNECTION)
    death_files = [f for f in os.listdir("dags/data/ingestion") if f.startswith("death_") and f.endswith(".txt")]
    for file in death_files:
        with open(f"dags/data/ingestion/{file}", 'r') as f:
            content = f.read()
        r.set(f"death_raw:{file}", content)
        r.sadd("imported_death_files", file)

def cleanse_death_data(redis_conn, city_geo_path, output_sql_path):
    # Simplified cleansing and SQL generation
    import redis
    r = redis.Redis(**REDIS_CONNECTION)
    death_files = r.smembers("imported_death_files")
    with open(output_sql_path, 'w') as f:
        f.write("INSERT INTO deaths (data) VALUES ('processed_data');")

def check_death_data_empty(sql_path):
    with open(sql_path, 'r') as f:
        content = f.read()
    return len(content.strip()) == 0

def generate_plant_sql(thermal_path, nuclear_path, output_sql_path):
    # Simplified SQL generation
    with open(output_sql_path, 'w') as f:
        f.write("INSERT INTO power_plants (data) VALUES ('plant_data');")

def clean_tmp_files(redis_conn, sql_path):
    import redis
    r = redis.Redis(**REDIS_CONNECTION)
    death_files = r.smembers("imported_death_files")
    for file in death_files:
        r.delete(f"death_raw:{file}")
    r.delete("imported_death_files")
    if os.path.exists(sql_path):
        os.remove(sql_path)

def execute_sql_file(sql_path):
    import psycopg2
    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    cursor = conn.cursor()
    with open(sql_path, 'r') as f:
        sql = f.read()
    cursor.execute(sql)
    conn.commit()
    cursor.close()
    conn.close()

# Ingestion pipeline ops
@op(out=Nothing)
def start_ingestion():
    pass

@op
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    download_file(url, output_path)

@op
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    download_file(url, output_path)

@op
def get_nuclear_data(get_nuclear_json):
    input_path = "dags/data/ingestion/nuclear_plants.json"
    output_path = "dags/data/ingestion/nuclear.csv"
    extract_csv_from_json(input_path, output_path)

@op
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    download_file(url, output_path)

@op
def get_death_resources(get_death_resource_list):
    resource_list_path = "dags/data/ingestion/death_resources.json"
    download_death_resources(resource_list_path, max_resources=5)

@op
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    download_file(url, output_path)

@op
def get_thermal_data(get_thermal_json):
    input_path = "dags/data/ingestion/thermal_plants.json"
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    extract_csv_from_json(input_path, output_path)

@op(ins={"nuclear_data": In(), "death_resources": In(), "thermal_data": In(), "city_geo": In()}, out=Nothing)
def end_ingestion(nuclear_data, death_resources, thermal_data, city_geo):
    pass

# Staging pipeline ops
@op(out=Nothing)
def start_staging():
    pass

@op
def import_nuclear_clean_data():
    input_path = "dags/data/ingestion/nuclear.csv"
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    clean_nuclear_data(input_path, output_path)

@op
def import_thermal_clean_data(import_nuclear_clean_data):
    input_path = "dags/data/ingestion/thermal_plants_.csv"
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    clean_thermal_data(input_path, output_path)

@op
def create_power_plants_table(import_thermal_clean_data):
    sql_path = "dags/sql/create_power_plant_table.sql"
    execute_sql_file(sql_path)

@op
def create_death_table():
    sql_path = "dags/sql/create_death_table.sql"
    execute_sql_file(sql_path)

@op
def load_data_from_ingestion(create_death_table):
    death_files_pattern = "dags/data/ingestion/death_*.txt"
    load_death_data_to_redis(death_files_pattern)

@op
def cleanse_death_data_op(load_data_from_ingestion):
    redis_conn = REDIS_CONNECTION
    city_geo_path = "dags/data/ingestion/city_geo_loc.csv"
    output_sql_path = "dags/sql/tmp/death_insert.sql"
    cleanse_death_data(redis_conn, city_geo_path, output_sql_path)

@op(out=DynamicOut())
def death_emptiness_check(cleanse_death_data_op):
    sql_path = "dags/sql/tmp/death_insert.sql"
    is_empty = check_death_data_empty(sql_path)
    if not is_empty:
        yield DynamicOutput("proceed", mapping_key="proceed")
    yield DynamicOutput("skip", mapping_key="skip")

@op
def store_deaths_in_postgres():
    sql_path = "dags/sql/tmp/death_insert.sql"
    execute_sql_file(sql_path)

@op
def clean_tmp_death_files(store_deaths_in_postgres):
    redis_conn = REDIS_CONNECTION
    sql_path = "dags/sql/tmp/death_insert.sql"
    clean_tmp_files(redis_conn, sql_path)

@op
def create_plant_persist_sql_query(create_power_plants_table):
    thermal_path = "dags/data/staging/thermal_plants_clean.csv"
    nuclear_path = "dags/data/staging/nuclear_clean_datas.csv"
    output_sql_path = "dags/sql/tmp/plant_insert.sql"
    generate_plant_sql(thermal_path, nuclear_path, output_sql_path)

@op
def store_plants_in_postgres(create_plant_persist_sql_query):
    sql_path = "dags/sql/tmp/plant_insert.sql"
    execute_sql_file(sql_path)

@op(ins={"plant_data": In(), "death_cleanup": In(default=None)}, out=Nothing)
def staging_end(plant_data, death_cleanup):
    pass

# Graph definitions
@graph
def ingestion_pipeline():
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resource_list = get_death_resource_list()
    death_resources = get_death_resources(death_resource_list)
    thermal_json = get_thermal_json()
    thermal_data = get_thermal_data(thermal_json)
    end_ingestion(nuclear_data, death_resources, thermal_data, city_geo)

@graph
def staging_pipeline():
    start = start_staging()
    nuclear_clean = import_nuclear_clean_data()
    thermal_clean = import_thermal_clean_data(nuclear_clean)
    plants_table = create_power_plants_table(thermal_clean)
    death_table = create_death_table()
    death_load = load_data_from_ingestion(death_table)
    death_cleanse = cleanse_death_data_op(death_load)
    emptiness_check = death_emptiness_check(death_cleanse)
    
    # Handle conditional branch
    proceed_branch = emptiness_check.filter(lambda x: x == "proceed").map(store_deaths_in_postgres)
    death_cleanup = proceed_branch.map(clean_tmp_death_files)
    skip_branch = emptiness_check.filter(lambda x: x == "skip")
    
    plant_sql = create_plant_persist_sql_query(plants_table)
    plant_store = store_plants_in_postgres(plant_sql)
    
    staging_end(plant_store, death_cleanup.collect())

# Top-level job
@op(out=Nothing)
def start_global():
    pass

@op(ins={"ingestion_result": In()}, out=Nothing)
def end_global(ingestion_result):
    pass

@job
def global_dag():
    start = start_global()
    ingestion_result = ingestion_pipeline()
    staging_result = staging_pipeline()
    end = end_global(staging_result)
    start >> ingestion_result >> staging_result >> end

if __name__ == "__main__":
    global_dag.execute_in_process()