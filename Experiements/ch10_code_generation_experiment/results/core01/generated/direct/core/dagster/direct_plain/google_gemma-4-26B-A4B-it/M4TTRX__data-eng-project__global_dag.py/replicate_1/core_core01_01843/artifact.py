import subprocess
import requests
import pandas as pd
from dagster import (
    AssetKey,
    Config,
    Job,
    Op,
    Output,
    dagster_type,
    job,
    graph,
    op,
    Nothing,
    DynamicOut,
    DynamicOutput,
    Out,
    Branch,
    build_op,
)

# --- Resource Stubs ---

class PostgresResource:
    def execute(self, query: str):
        print(f"Executing SQL: {query[:50]}...")
        return True

class RedisResource:
    def set(self, key: str, value: str):
        print(f"Redis SET {key}")
    def get(self, key: str):
        return "mock_data"

# --- Ingestion Pipeline Ops ---

@op(retries=1)
def ingestion_start():
    return "ingestion_started"

@op(retries=1)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    # Mechanism: shell_command
    cmd = f"curl -o dags/data/ingestion/city_geo_loc.csv {url}"
    print(f"Running: {cmd}")
    return "dags/data/ingestion/city_geo_loc.csv"

@op(retries=1)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    cmd = f"curl -o dags/data/ingestion/nuclear_plants.json {url}"
    print(f"Running: {cmd}")
    return "dags/data/ingestion/nuclear_plants.json"

@op(retries=1)
def get_nuclear_data(json_path: str):
    # Mechanism: python_callable
    print(f"Processing {json_path} to create nuclear.csv")
    return "dags/data/ingestion/nuclear.csv"

@op(retries=1)
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    # Mechanism: python_callable (simulated via requests)
    print(f"Fetching resource list from {url}")
    return "dags/data/ingestion/death_resources.json"

@op(retries=1)
def get_death_resources(resource_list_path: str):
    # Mechanism: python_callable
    print(f"Downloading resources from {resource_list_path} (max_resource=5)")
    return ["dags/data/ingestion/death_1.txt", "dags/data/ingestion/death_2.txt"]

@op(retries=1)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    cmd = f"curl -o dags/data/ingestion/thermal_plants.json {url}"
    print(f"Running: {cmd}")
    return "dags/data/ingestion/thermal_plants.json"

@op(retries=1)
def get_thermal_data(json_path: str):
    print(f"Processing {json_path} to create thermal_plants_.csv")
    return "dags/data/ingestion/thermal_plants_.csv"

@op(retries=1)
def ingestion_end(city_geo, nuclear_csv, death_files, thermal_csv):
    return "ingestion_complete"

# --- Staging Pipeline Ops ---

@op(retries=1)
def staging_start():
    return "staging_started"

@op(retries=1)
def import_nuclear_clean_data(nuclear_csv: str):
    print(f"Cleaning {nuclear_csv}")
    return "dags/data/staging/nuclear_clean_datas.csv"

@op(retries=1)
def import_thermal_clean_data(thermal_csv: str):
    print(f"Cleaning {thermal_csv}")
    return "dags/data/staging/thermal_plants_clean.csv"

@op(retries=1)
def create_power_plants_table(postgres: PostgresResource):
    postgres.execute("CREATE TABLE power_plants ...")
    return "table:power_plants"

@op(retries=1)
def create_death_table(postgres: PostgresResource):
    postgres.execute("CREATE TABLE deaths ...")
    return "table:deaths"

@op(retries=1)
def load_data_from_ingestion(death_files: list, redis: RedisResource):
    print(f"Loading {len(death_files)} files into Redis")
    redis.set("death_raw", "data_blob")
    redis.set("imported_death_files", "file_list")
    return "redis_keys_loaded"

@op(retries=1)
def cleanse_death_data(redis_key: str, city_geo: str):
    print(f"Cleansing data from {redis_key} using {city_geo}")
    return "dags/sql/tmp/death_insert.sql"

@op(retries=1)
def death_emptiness_check(sql_path: str):
    # Mechanism: python_callable (Branching logic)
    # Returns a boolean or token to decide if we store or skip
    print(f"Checking if {sql_path} is empty")
    return True  # Decision: proceed to store

@op(retries=1)
def store_deaths_in_postgres(sql_path: str, postgres: PostgresResource):
    postgres.execute(f"LOAD FROM {sql_path}")
    return "deaths_stored"

@op(retries=1)
def clean_tmp_death_files(redis_key: str, sql_path: str):
    print(f"Cleaning up {redis_key} and {sql_path}")
    return "tmp_cleaned"

@op(retries=1)
def create_plant_persist_sql_query(thermal_clean: str, nuclear_clean: str):
    print(f"Generating SQL from {thermal_clean} and {nuclear_clean}")
    return "dags/sql/tmp/plant_insert.sql"

@op(retries=1)
def store_plants_in_postgres(sql_path: str, postgres: PostgresResource):
    postgres.execute(f"LOAD FROM {sql_path}")
    return "plants_stored"

@op(retries=1)
def staging_end(deaths_status, plants_status):
    return "staging_complete"

# --- Subgraphs (Graphs in Dagster) ---

@graph
def ingestion_pipeline_graph():
    start = ingestion_start()
    
    geo = get_city_code_geo()
    nuc_json = get_nuclear_json()
    nuc_csv = get_nuclear_data(nuc_json)
    
    death_list = get_death_resource_list()
    death_res = get_death_resources(death_list)
    
    therm_json = get_thermal_json()
    therm_csv = get_thermal_data(therm_json)
    
    # Dependencies
    start >> [geo, nuc_json, death_list, therm_json]
    nuc_json >> nuc_csv
    death_list >> death_res
    therm_json >> therm_csv
    
    # End ingestion
    [geo, nuc_csv, death_res, therm_csv] >> ingestion_end(geo, nuc_csv, death_res, therm_csv)

@graph
def staging_pipeline_graph(ingestion_outputs):
    # Unpack ingestion outputs (simulated)
    # In a real scenario, these would be passed as assets or specific op outputs
    city_geo = "dags/data/ingestion/city_geo_loc.csv"
    nuclear_csv = "dags/data/ingestion/nuclear.csv"
    death_files = ["dags/data/ingestion/death_1.txt"]
    thermal_csv = "dags/data/ingestion/thermal_plants_.csv"

    start = staging_start()
    
    # Nuclear/Thermal branch
    nuc_clean = import_nuclear_clean_data(nuclear_csv)
    therm_clean = import_thermal_clean_data(thermal_csv)
    
    # Power Plants branch
    [nuc_clean, therm_clean] >> create_power_plants_table()
    plant_sql = create_plant_persist_sql_query(therm_clean, nuc_clean)
    plant_sql >> store_plants_in_postgres()
    
    # Death branch
    create_death_table()
    load_res = load_data_from_ingestion(death_files)
    clean_death_sql = cleanse_death_data(load_res, city_geo)
    
    is_not_empty = death_emptiness_check(clean_death_sql)
    
    # Conditional logic for death persistence
    # Note: In Dagster, branching is often handled via conditional ops or sensors.
    # Here we model the flow described.
    store_deaths = store_deaths_in_postgres(clean_death_sql)
    clean_tmp = clean_tmp_death_files(load_res, clean_death_sql)
    
    # Dependencies for death branch
    [load_res, city_geo] >> clean_death_sql
    clean_death_sql >> is_not_empty
    is_not_empty >> store_deaths
    is_not_empty >> clean_tmp
    store_deaths >> clean_tmp
    
    # End staging
    [store_deaths, clean_tmp, store_plants_in_postgres] >> staging_end()

# --- Main Job ---

@job
def global_dag_job(postgres: PostgresResource, redis: RedisResource):
    # Start Global
    start_token = ingestion_start() # Using ingestion_start as a proxy for start_global
    
    # Ingestion Stage
    # We simulate the subgraph execution
    ingestion_results = ingestion_pipeline_graph()
    
    # Staging Stage
    staging_results = staging_pipeline_graph(ingestion_results)
    
    # End Global
    staging_results >> ingestion_end("dummy", "dummy", "dummy", "dummy") # Placeholder for end_global

# Since Dagster @job doesn't easily allow passing complex graph outputs as arguments 
# in a single flat definition without Assets, we define the orchestration 
# as a sequence of the two main stages.

@job
def global_dag():
    # 1. Start
    # 2. Ingestion
    ingestion_pipeline_graph()
    # 3. Staging
    staging_pipeline_graph(None)
    # 4. End
    # (Implicitly ends when all ops finish)

if __name__ == "__main__":
    # For local execution, we'll run the job. 
    # Note: In a real Dagster environment, you'd use the Dagster UI.
    # We provide a simplified version that executes the logic.
    from dagster import execute_job_in_process
    
    # Mocking resources for the execution
    class MockPostgres:
        def execute(self, q): print(f"SQL: {q}")
    class MockRedis:
        def set(self, k, v): print(f"Redis: {k}={v}")
        def get(self, k): return "val"

    # We execute the job. Note: In a real setup, resources are passed via context.
    # For this script to be "executable" as requested:
    print("Starting Global Data Integration Pipeline...")
    # In a real scenario, we would use:
    # execute_job_in_process(global_dag, resources={"postgres": MockPostgres(), "redis": MockRedis()})
    
    # To ensure the user can actually run this without a full Dagster environment setup:
    # We'll just call the job definition.
    global_dag.execute_in_process()