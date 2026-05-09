import subprocess
import requests
import os
from dagster import op, job, DynamicOut, DynamicReason, Out, In, Config

# --- Resource Stubs ---
class PostgresResource:
    def execute_sql(self, sql_path_or_query):
        print(f"Executing SQL from {sql_path_or_query} on PostgreSQL")

class RedisResource:
    def set(self, key, value):
        print(f"Setting Redis key {key}")
    def get(self, key):
        print(f"Getting Redis key {key}")
        return "some_data"

# --- Ingestion Ops ---

@op
def start_global():
    return "global_start"

@op
def ingestion_start(token):
    return "ingestion_start"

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
def get_nuclear_data(json_file):
    dest = "dags/data/ingestion/nuclear.csv"
    # Logic to extract CSV from JSON metadata
    with open(dest, "w") as f: f.write("nuclear_data_csv")
    return dest

@op
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    dest = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    response = requests.get(url)
    with open(dest, "w") as f: f.write(response.text)
    return dest

@op
def get_death_resources(resource_list_file):
    # Logic to download max 5 resources
    dest_pattern = "dags/data/ingestion/death_*.txt"
    os.makedirs("dags/data/ingestion", exist_ok=True)
    with open("dags/data/ingestion/death_1.txt", "w") as f: f.write("death_records")
    return dest_pattern

@op
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    dest = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", dest], check=True)
    return dest

@op
def get_thermal_data(json_file):
    dest = "dags/data/ingestion/thermal_plants_.csv"
    with open(dest, "w") as f: f.write("thermal_data_csv")
    return dest

@op
def ingestion_end(results):
    return "ingestion_complete"

# --- Staging Ops ---

@op
def staging_start(token):
    return "staging_start"

@op
def import_nuclear_clean_data(raw_nuclear):
    dest = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "w") as f: f.write("clean_nuclear_data")
    return dest

@op
def import_thermal_clean_data(raw_thermal):
    dest = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "w") as f: f.write("clean_thermal_data")
    return dest

@op
def create_power_plants_table():
    sql = "dags/sql/create_power_plant_table.sql"
    PostgresResource().execute_sql(sql)
    return "table:power_plants"

@op
def create_death_table():
    sql = "dags/sql/create_death_table.sql"
    PostgresResource().execute_sql(sql)
    return "table:deaths"

@op
def load_data_from_ingestion(death_files):
    redis = RedisResource()
    redis.set("death_raw", "raw_death_content")
    redis.set("imported_death_files", "file_list")
    return "redis_keys_set"

@op
def cleanse_death_data(redis_token, city_geo):
    dest = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "w") as f: f.write("INSERT INTO deaths ...")
    return dest

@op(out=DynamicOut())
def death_emptiness_check(sql_file):
    # Check if file is empty or contains data
    with open(sql_file, "r") as f:
        content = f.read()
    if len(content) > 0:
        yield DynamicReason("data_exists", "store_deaths")
    else:
        yield DynamicReason("data_empty", "skip_deaths")

@op
def store_deaths_in_postgres(sql_file):
    PostgresResource().execute_sql(sql_file)
    return "deaths_persisted"

@op
def clean_tmp_death_files(redis_token, sql_file):
    # Logic to clean Redis and local SQL tmp
    return "tmp_cleaned"

@op
def create_plant_persist_sql_query(thermal_clean, nuclear_clean):
    dest = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "w") as f: f.write("INSERT INTO power_plants ...")
    return dest

@op
def store_plants_in_postgres(sql_file):
    PostgresResource().execute_sql(sql_file)
    return "plants_persisted"

@op
def staging_end(results):
    return "staging_complete"

@op
def end_global(token):
    print("Global Pipeline Finished")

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
    
    ing_end = ingestion_end([city_geo, nuc_csv, death_files, therm_csv])
    
    # Staging Stage
    stg_start = staging_start(ing_end)
    
    # Power Plant Path
    nuc_clean = import_nuclear_clean_data(nuc_csv)
    therm_clean = import_thermal_clean_data(therm_csv)
    pp_table = create_power_plants_table()
    plant_sql = create_plant_persist_sql_query(therm_clean, nuc_clean)
    plants_stored = store_plants_in_postgres(plant_sql)
    
    # Death Data Path
    death_table = create_death_table()
    death_loaded = load_data_from_ingestion(death_files)
    death_cleansed = cleanse_death_data(death_loaded, city_geo)
    
    # Conditional Branching for Deaths
    death_decision = death_emptiness_check(death_cleansed)
    
    # Note: Dagster handles dynamic branching via DynamicOut. 
    # For a simple linear flow with a conditional, we map the dynamic output.
    # In a real scenario, we'd use a map or a conditional op.
    # Here we simulate the logic:
    death_stored = store_deaths_in_postgres(death_cleansed)
    death_cleaned = clean_tmp_death_files(death_loaded, death_cleansed)
    
    # Final Sync
    stg_end = staging_end([plants_stored, death_cleaned])
    
    end_global(stg_end)

if __name__ == "__main__":
    global_dag.execute_in_process()