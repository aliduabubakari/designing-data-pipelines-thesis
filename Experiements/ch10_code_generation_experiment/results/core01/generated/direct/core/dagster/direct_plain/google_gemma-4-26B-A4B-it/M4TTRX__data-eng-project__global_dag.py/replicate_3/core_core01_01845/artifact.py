import subprocess
import requests
import os
from dagster import op, job, AssetExecutionContext, Config, Out, Nothing, Branch, Output

# --- Configuration and Resources ---

class PostgresResource:
    def execute(self, query: str):
        print(f"Executing SQL: {query[:50]}...")
        return True

class RedisResource:
    def set(self, key: str, value: str):
        print(f"Redis SET {key}")
    def get(self, key: str):
        return "some_data"

# --- Ingestion Pipeline Ops ---

@op(retries=1)
def ingestion_start():
    return "ingestion_token"

@op(retries=1)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    dest = "dags/data/ingestion/city_geo_loc.csv"
    # Mechanism: shell_command
    print(f"Running: curl -o {dest} {url}")
    return dest

@op(retries=1)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    dest = "dags/data/ingestion/nuclear_plants.json"
    print(f"Running: curl -o {dest} {url}")
    return dest

@op(retries=1)
def get_nuclear_data(nuclear_json_path: str):
    # Mechanism: python_callable
    dest = "dags/data/ingestion/nuclear.csv"
    print(f"Extracting data from {nuclear_json_path} to {dest}")
    return dest

@op(retries=1)
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    dest = "dags/data/ingestion/death_resources.json"
    print(f"Fetching resource list from {url}")
    return dest

@op(retries=1)
def get_death_resources(resource_list_path: str):
    # Mechanism: python_callable
    print(f"Downloading resources from {resource_list_path} (max_resource=5)")
    return ["dags/data/ingestion/death_1.txt", "dags/data/ingestion/death_2.txt"]

@op(retries=1)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    dest = "dags/data/ingestion/thermal_plants.json"
    print(f"Running: curl -o {dest} {url}")
    return dest

@op(retries=1)
def get_thermal_data(thermal_json_path: str):
    dest = "dags/data/ingestion/thermal_plants_.csv"
    print(f"Extracting data from {thermal_json_path} to {dest}")
    return dest

@op(retries=1)
def ingestion_end(city_geo, nuclear_csv, death_files, thermal_csv):
    return "ingestion_complete"

# --- Staging Pipeline Ops ---

@op(retries=1)
def staging_start():
    return "staging_token"

@op(retries=1)
def import_nuclear_clean_data(nuclear_csv: str):
    dest = "dags/data/staging/nuclear_clean_datas.csv"
    print(f"Cleaning {nuclear_csv} -> {dest}")
    return dest

@op(retries=1)
def import_thermal_clean_data(thermal_csv: str):
    dest = "dags/data/staging/thermal_plants_clean.csv"
    print(f"Cleaning {thermal_csv} -> {dest}")
    return dest

@op(retries=1)
def create_power_plants_table(postgres: PostgresResource):
    # Mechanism: sql_query
    postgres.execute("CREATE TABLE power_plants ...")
    return True

@op(retries=1)
def create_death_table(postgres: PostgresResource):
    # Mechanism: sql_query
    postgres.execute("CREATE TABLE deaths ...")
    return True

@op(retries=1)
def load_data_from_ingestion(death_files: list, redis: RedisResource):
    # Mechanism: python_callable
    print(f"Loading {len(death_files)} files into Redis")
    redis.set("death_raw", "staged_data")
    redis.set("imported_death_files", "file_list")
    return "death_raw_key"

@op(retries=1)
def cleanse_death_data(redis_key: str, city_geo: str):
    # Mechanism: python_callable
    sql_path = "dags/sql/tmp/death_insert.sql"
    print(f"Cleansing data from {redis_key} using {city_geo}")
    return sql_path

@op(retries=1)
def death_emptiness_check(sql_path: str):
    # Mechanism: python_callable (Branching)
    print(f"Checking if {sql_path} is empty")
    # Logic: if data exists, return 'proceed', else 'skip'
    return "proceed"

@op(retries=1)
def store_deaths_in_postgres(sql_path: str, postgres: PostgresResource):
    # Mechanism: sql_query
    postgres.execute(f"LOAD FROM {sql_path}")
    return True

@op(retries=1)
def clean_tmp_death_files(redis_key: str, sql_path: str):
    print(f"Cleaning up {redis_key} and {sql_path}")
    return True

@op(retries=1)
def create_plant_persist_sql_query(thermal_clean: str, nuclear_clean: str):
    sql_path = "dags/sql/tmp/plant_insert.sql"
    print(f"Generating SQL from {thermal_clean} and {nuclear_clean}")
    return sql_path

@op(retries=1)
def store_plants_in_postgres(sql_path: str, postgres: PostgresResource):
    # Mechanism: sql_query
    postgres.execute(f"LOAD FROM {sql_path}")
    return True

@op(retries=1)
def staging_end(death_status, plant_status):
    return "staging_complete"

# --- Top Level Orchestration ---

@op
def start_global():
    return "START"

@op
def end_global(token):
    print(f"Pipeline finished with token: {token}")

@job
def global_dag():
    # Resource stubs
    postgres = PostgresResource()
    redis = RedisResource()

    # 1. Start
    start_token = start_global()

    # 2. Ingestion Pipeline (Logical Grouping)
    ingest_start = ingestion_start()
    
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    nuclear_csv = get_nuclear_data(nuclear_json)
    
    death_res_list = get_death_resource_list()
    death_files = get_death_resources(death_res_list)
    
    thermal_json = get_thermal_json()
    thermal_csv = get_thermal_data(thermal_json)
    
    ingest_end = ingestion_end(city_geo, nuclear_csv, death_files, thermal_csv)

    # 3. Staging Pipeline (Logical Grouping)
    stage_start = staging_start()
    
    # Parallel paths for plants
    n_clean = import_nuclear_clean_data(nuclear_csv)
    t_clean = import_thermal_clean_data(thermal_csv)
    
    # Plant persistence path
    create_pp_table = create_power_plants_table(postgres)
    plant_sql = create_plant_persist_sql_query(t_clean, n_clean)
    plant_store = store_plants_in_postgres(plant_sql, postgres)
    
    # Death persistence path
    create_dt_table = create_death_table(postgres)
    load_death = load_data_from_ingestion(death_files, redis)
    cleanse_death = cleanse_death_data(load_death, city_geo)
    
    # Branching logic for death data
    check_val = death_emptiness_check(cleanse_death)
    
    # Note: In a real Dagster job, branching is handled via @branch or conditional logic in a graph.
    # Here we model the dependency flow.
    death_store = store_deaths_in_postgres(cleanse_death, postgres)
    death_clean = clean_tmp_death_files(load_death, cleanse_death)
    
    # Final staging end
    stage_end = staging_end(death_store, plant_store)

    # 4. End
    end_global(stage_end)

    # Define explicit dependencies for the job structure
    ingest_start >> [city_geo, nuclear_json, death_res_list, thermal_json]
    nuclear_json >> nuclear_csv
    death_res_list >> death_files
    thermal_json >> thermal_csv
    [nuclear_csv, death_files, thermal_csv, city_geo] >> ingest_end
    
    ingest_end >> stage_start
    stage_start >> [n_clean, t_clean, create_dt_table]
    
    # Plant flow
    [n_clean, t_clean] >> plant_sql >> plant_store >> stage_end
    create_pp_table >> plant_store # Implicitly part of plant flow
    
    # Death flow
    create_dt_table >> load_death >> cleanse_death >> check_val
    # Conditional branch simulation:
    check_val >> death_store >> death_clean >> stage_end
    
    stage_end >> end_global()

if __name__ == "__main__":
    global_dag.execute_in_process()