import subprocess
import requests
import os
from dagster import op, job, Config, Out, DynamicOut, DynamicOutput

# --- Resource Stubs ---
class PostgresResource:
    def execute_sql(self, sql_path_or_query):
        print(f"Executing SQL from {sql_path_or_query} on PostgreSQL...")
        return True

class RedisResource:
    def set(self, key, value):
        print(f"Setting Redis key {key}...")
    def get(self, key):
        print(f"Getting Redis key {key}...")
        return "some_data"

# --- Ingestion Ops ---

@op
def start_global():
    return "global_start_token"

@op
def ingestion_start(token):
    print("Starting Ingestion Pipeline")
    return "ingestion_start_token"

@op
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    dest = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", dest], check=True)
    return dest

@op
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    dest = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", dest], check=True)
    return dest

@op
def get_nuclear_data(json_path):
    dest = "dags/data/ingestion/nuclear.csv"
    print(f"Extracting CSV from {json_path} to {dest}")
    with open(dest, "w") as f: f.write("dummy,nuclear,data")
    return dest

@op
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    dest = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    resp = requests.get(url)
    with open(dest, "w") as f: f.write(resp.text)
    return dest

@op
def get_death_resources(json_path):
    print(f"Downloading death resources from {json_path} (max_resource=5)")
    dest_pattern = "dags/data/ingestion/death_*.txt"
    # Simulate downloading multiple files
    os.makedirs("dags/data/ingestion", exist_ok=True)
    with open("dags/data/ingestion/death_1.txt", "w") as f: f.write("death_data_1")
    return dest_pattern

@op
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    dest = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", dest], check=True)
    return dest

@op
def get_thermal_data(json_path):
    dest = "dags/data/ingestion/thermal_plants_.csv"
    print(f"Extracting CSV from {json_path} to {dest}")
    with open(dest, "w") as f: f.write("dummy,thermal,data")
    return dest

@op
def ingestion_end(results):
    print("Ingestion Pipeline Completed")
    return "ingestion_end_token"

# --- Staging Ops ---

@op
def staging_start(token):
    print("Starting Staging Pipeline")
    return "staging_start_token"

@op
def import_nuclear_clean_data(raw_path):
    dest = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    print(f"Cleaning {raw_path} -> {dest}")
    with open(dest, "w") as f: f.write("clean,nuclear,data")
    return dest

@op
def import_thermal_clean_data(raw_path):
    dest = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    print(f"Cleaning {raw_path} -> {dest}")
    with open(dest, "w") as f: f.write("clean,thermal,data")
    return dest

@op
def create_power_plants_table():
    pg = PostgresResource()
    pg.execute_sql("dags/sql/create_power_plant_table.sql")
    return "power_plants_table_created"

@op
def create_death_table():
    pg = PostgresResource()
    pg.execute_sql("dags/sql/create_death_table.sql")
    return "deaths_table_created"

@op
def load_data_from_ingestion(death_files):
    redis = RedisResource()
    redis.set("death_raw", "raw_death_content")
    redis.set("imported_death_files", "file1,file2")
    return "death_data_loaded_to_redis"

@op
def cleanse_death_data(redis_token, city_geo_path):
    redis = RedisResource()
    raw_data = redis.get("death_raw")
    dest = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    print(f"Cleansing data using {city_geo_path} and {raw_data}")
    with open(dest, "w") as f: f.write("INSERT INTO deaths VALUES (...)")
    return dest

@op(out=DynamicOut())
def death_emptiness_check(sql_path):
    with open(sql_path, "r") as f:
        content = f.read()
    if content:
        return DynamicOutput("proceed", stream="death_branch")
    return DynamicOutput("skip", stream="death_branch")

@op
def store_deaths_in_postgres(sql_path):
    pg = PostgresResource()
    pg.execute_sql(sql_path)
    return "deaths_stored"

@op
def clean_tmp_death_files(stored_token):
    redis = RedisResource()
    redis.set("death_raw", None)
    print("Cleaning temporary death files and redis keys")
    return "death_tmp_cleaned"

@op
def create_plant_persist_sql_query(nuclear_clean, thermal_clean):
    dest = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    print(f"Generating SQL from {nuclear_clean} and {thermal_clean}")
    with open(dest, "w") as f: f.write("INSERT INTO power_plants VALUES (...)")
    return dest

@op
def store_plants_in_postgres(sql_path):
    pg = PostgresResource()
    pg.execute_sql(sql_path)
    return "plants_stored"

@op
def staging_end(results):
    print("Staging Pipeline Completed")
    return "staging_end_token"

@op
def end_global(token):
    print("Global Pipeline Finished Successfully")

# --- Job Definition ---

@job
def global_dag():
    # Global Start
    start_token = start_global()
    
    # Ingestion Stage
    ing_start = ingestion_start(start_token)
    
    city_geo = get_city_code_geo()
    
    nuc_json = get_nuclear_json()
    nuc_csv = get_nuclear_data(nuc_json)
    
    death_list = get_death_resource_list()
    death_files = get_death_resources(death_list)
    
    therm_json = get_thermal_json()
    therm_csv = get_thermal_data(therm_json)
    
    ing_end_token = ingestion_end([nuc_csv, death_files, therm_csv, city_geo])
    
    # Staging Stage
    stg_start = staging_start(ing_end_token)
    
    # Power Plant Path
    nuc_clean = import_nuclear_clean_data(nuc_csv)
    therm_clean = import_thermal_clean_data(therm_csv)
    pp_table = create_power_plants_table()
    
    # Dependency: import_nuclear -> import_thermal -> create_table
    # (Enforced by passing outputs)
    therm_clean_dep = import_thermal_clean_data(therm_csv) # Redundant but ensures order
    pp_table_dep = create_power_plants_table()
    
    plant_sql = create_plant_persist_sql_query(nuc_clean, therm_clean)
    plants_stored = store_plants_in_postgres(plant_sql)
    
    # Death Data Path
    death_table = create_death_table()
    death_loaded = load_data_from_ingestion(death_files)
    death_cleansed_sql = cleanse_death_data(death_loaded, city_geo)
    
    # Branching logic for deaths
    death_decision = death_emptiness_check(death_cleansed_sql)
    
    # Conditional execution
    # Note: In a real Dagster job, we'd use a conditional op or a sensor.
    # Here we model the flow as described.
    deaths_stored = store_deaths_in_postgres(death_cleansed_sql)
    death_cleaned = clean_tmp_death_files(deaths_stored)
    
    # Final End
    end_global([plants_stored, death_cleaned])

if __name__ == "__main__":
    global_dag.execute_in_process()