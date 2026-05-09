import subprocess
import requests
import os
from dagster import op, job, Config, Out, DynamicOut, DynamicOutput

# --- Resource Stubs ---
class PostgresResource:
    def execute_sql(self, sql_file_path: str):
        print(f"Executing SQL from {sql_file_path} against PostgreSQL...")

class RedisResource:
    def set(self, key, value):
        print(f"Setting Redis key {key}...")
    def delete(self, key):
        print(f"Deleting Redis key {key}...")

postgres_res = PostgresResource()
redis_res = RedisResource()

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
def get_nuclear_data(json_path):
    dest = "dags/data/ingestion/nuclear.csv"
    # Mock extraction logic
    with open(json_path, 'r') as f:
        _ = f.read()
    with open(dest, 'w') as f:
        f.write("nuclear_data_csv")
    return dest

@op
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    dest = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    resp = requests.get(url)
    with open(dest, 'w') as f:
        f.write(resp.text)
    return dest

@op
def get_death_resources(json_path):
    # max_resource=5 logic
    dest_pattern = "dags/data/ingestion/death_*.txt"
    print(f"Downloading resources from {json_path} to {dest_pattern}")
    # Mock download
    os.makedirs("dags/data/ingestion", exist_ok=True)
    with open("dags/data/ingestion/death_1.txt", "w") as f:
        f.write("death_record_data")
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
    with open(json_path, 'r') as f:
        _ = f.read()
    with open(dest, 'w') as f:
        f.write("thermal_data_csv")
    return dest

@op
def ingestion_end(results):
    print("Ingestion stage completed.")
    return "ingestion_end"

# --- Staging Ops ---

@op
def staging_start(token):
    return "staging_start"

@op
def import_nuclear_clean_data(raw_path):
    dest = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(raw_path, 'r') as f:
        data = f.read()
    with open(dest, 'w') as f:
        f.write(f"cleaned_{data}")
    return dest

@op
def import_thermal_clean_data(raw_path):
    dest = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(raw_path, 'r') as f:
        data = f.read()
    with open(dest, 'w') as f:
        f.write(f"cleaned_{data}")
    return dest

@op
def create_power_plants_table():
    postgres_res.execute_sql("dags/sql/create_power_plant_table.sql")
    return "table:power_plants"

@op
def create_death_table():
    postgres_res.execute_sql("dags/sql/create_death_table.sql")
    return "table:deaths"

@op
def load_data_from_ingestion(death_files):
    redis_res.set("death_raw", "raw_data_blob")
    redis_res.set("imported_death_files", "file_list")
    return "redis_keys_set"

@op
def cleanse_death_data(redis_token, city_geo_path):
    dest = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(city_geo_path, 'r') as f:
        _ = f.read()
    with open(dest, 'w') as f:
        f.write("INSERT INTO deaths ...")
    return dest

@op(out=DynamicOut())
def death_emptiness_check(sql_path):
    with open(sql_path, 'r') as f:
        content = f.read()
    if content:
        return DynamicOutput("proceed", mapping=[])
    else:
        return DynamicOutput("skip", mapping=[])

@op
def store_deaths_in_postgres(sql_path):
    postgres_res.execute_sql(sql_path)
    return "deaths_stored"

@op
def clean_tmp_death_files(redis_token, sql_path):
    redis_res.delete("death_raw")
    if os.path.exists(sql_path):
        os.remove(sql_path)
    return "cleaned"

@op
def create_plant_persist_sql_query(thermal_clean, nuclear_clean):
    dest = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, 'w') as f:
        f.write("INSERT INTO power_plants ...")
    return dest

@op
def store_plants_in_postgres(sql_path):
    postgres_res.execute_sql(sql_path)
    return "plants_stored"

@op
def staging_end(results):
    print("Staging stage completed.")
    return "staging_end"

@op
def end_global(token):
    print("Global pipeline finished.")

# --- Job Definition ---

@job
def global_dag():
    # Global Start
    start_token = start_global()
    
    # Ingestion Pipeline
    ing_start = ingestion_start(start_token)
    
    city_geo = get_city_code_geo()
    
    nuc_json = get_nuclear_json()
    nuc_csv = get_nuclear_data(nuc_json)
    
    death_list = get_death_resource_list()
    death_files = get_death_resources(death_list)
    
    therm_json = get_thermal_json()
    therm_csv = get_thermal_data(therm_json)
    
    ing_end = ingestion_end([city_geo, nuc_csv, death_files, therm_csv])
    
    # Staging Pipeline
    stg_start = staging_start(ing_end)
    
    # Power Plant Path
    nuc_clean = import_nuclear_clean_data(nuc_csv)
    therm_clean = import_thermal_clean_data(therm_csv)
    pp_table = create_power_plants_table()
    plant_sql = create_plant_persist_sql_query(therm_clean, nuc_clean)
    store_plants = store_plants_in_postgres(plant_sql)
    
    # Death Data Path
    death_table = create_death_table()
    load_death = load_data_from_ingestion(death_files)
    cleanse_death = cleanse_death_data(load_death, city_geo)
    
    # Conditional Branching for Deaths
    death_decision = death_emptiness_check(cleanse_death)
    
    # We use a simple conditional check in a wrapper or handle via the decision token
    # In Dagster, for a simple linear flow with a gate, we can use the output of the check
    # Since we need to handle the "proceed" branch:
    
    # Note: To strictly follow the "death_emptiness_check -> store_deaths" 
    # and "death_emptiness_check -> staging_end" logic:
    
    # We simulate the branch by passing the decision
    # In a real production scenario, one might use a sensor or a conditional op
    # Here we implement the logic as a sequence where store_deaths only runs if decision is 'proceed'
    
    # For the sake of a single executable job, we'll treat the decision as a trigger
    # We'll use a helper op to handle the conditional execution
    
    @op
    def conditional_death_persistence(decision, sql_path):
        if decision == "proceed":
            store_deaths_in_postgres.execute(sql_path)
            clean_tmp_death_files.execute("redis_keys_set", sql_path)
            return "deaths_processed"
        return "deaths_skipped"

    death_processed = conditional_death_persistence(death_decision, cleanse_death)
    
    # Final End
    stg_end = staging_end([store_plants, death_processed])
    end_global(stg_end)

if __name__ == "__main__":
    global_dag().execute_in_process()