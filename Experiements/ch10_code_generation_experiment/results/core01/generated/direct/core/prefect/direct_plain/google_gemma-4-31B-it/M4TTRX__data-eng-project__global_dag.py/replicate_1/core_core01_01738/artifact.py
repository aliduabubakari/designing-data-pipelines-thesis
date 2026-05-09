import subprocess
import requests
import os
from prefect import flow, task

# --- Configuration & Constants ---
# These would typically be environment variables or Prefect blocks
POSTGRES_CONN = "postgresql://user:pass@localhost:5432/postgres_default"
REDIS_HOST = "redis:6379"

# --- Ingestion Tasks ---

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    dest = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", dest], check=True)
    return dest

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    dest = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", dest], check=True)
    return dest

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path):
    dest = "dags/data/ingestion/nuclear.csv"
    # Logic to extract CSV from JSON metadata
    with open(json_path, 'r') as f:
        _ = f.read() 
    with open(dest, 'w') as f:
        f.write("dummy,nuclear,data")
    return dest

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    dest = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    response = requests.get(url)
    with open(dest, 'w') as f:
        f.write(response.text)
    return dest

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path, max_resource=5):
    # Logic to download multiple files based on JSON list
    dest_pattern = "dags/data/ingestion/death_*.txt"
    os.makedirs(os.path.dirname(dest_pattern), exist_ok=True)
    # Mocking download of max_resource files
    for i in range(max_resource):
        with open(f"dags/data/ingestion/death_{i}.txt", 'w') as f:
            f.write(f"death record {i}")
    return dest_pattern

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    dest = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", dest], check=True)
    return dest

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path):
    dest = "dags/data/ingestion/thermal_plants_.csv"
    with open(json_path, 'r') as f:
        _ = f.read()
    with open(dest, 'w') as f:
        f.write("dummy,thermal,data")
    return dest

# --- Staging Tasks ---

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(raw_path):
    dest = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    # Transformation logic
    with open(raw_path, 'r') as src, open(dest, 'w') as dst:
        dst.write(src.read().upper())
    return dest

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(raw_path):
    dest = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    # Transformation logic
    with open(raw_path, 'r') as src, open(dest, 'w') as dst:
        dst.write(src.read().upper())
    return dest

@task(retries=1, retry_delay_seconds=10)
def execute_sql_query(sql_file):
    # Mocking SQL execution against PostgreSQL
    print(f"Executing SQL from {sql_file} on {POSTGRES_CONN}")
    return True

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion():
    # Mocking Redis interaction
    print(f"Loading death files into Redis at {REDIS_HOST}")
    return "redis_key:death_raw"

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_key, geo_path):
    dest = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, 'w') as f:
        f.write("INSERT INTO deaths VALUES ('mock');")
    return dest

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path):
    with open(sql_path, 'r') as f:
        content = f.read()
    return len(content) > 0

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_key, sql_path):
    print(f"Cleaning up {redis_key} and {sql_path}")
    return True

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(thermal_clean, nuclear_clean):
    dest = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, 'w') as f:
        f.write("INSERT INTO power_plants VALUES ('mock');")
    return dest

# --- Sub-Flows ---

@flow
def ingestion_pipeline():
    # Parallel execution of initial downloads
    f1 = get_city_code_geo.submit()
    f2 = get_nuclear_json.submit()
    f3 = get_death_resource_list.submit()
    f4 = get_thermal_json.submit()

    # Dependent data extraction
    nuclear_data = get_nuclear_data(f2.result())
    death_resources = get_death_resources(f3.result())
    thermal_data = get_thermal_data(f4.result())
    
    return {
        "city_geo": f1.result(),
        "nuclear_csv": nuclear_data,
        "death_files": death_resources,
        "thermal_csv": thermal_data
    }

@flow
def staging_pipeline(ingestion_results):
    # Parallel start tasks
    f_nuc = import_nuclear_clean_data.submit(ingestion_results["nuclear_csv"])
    f_thm = import_thermal_clean_data.submit(ingestion_results["thermal_csv"])
    f_pp_tab = execute_sql_query.submit("dags/sql/create_power_plant_table.sql")
    f_d_tab = execute_sql_query.submit("dags/sql/create_death_table.sql")

    # Death data path
    load_death = load_data_from_ingestion(f_d_tab.result())
    clean_death = cleanse_death_data(load_death, ingestion_results["city_geo"])
    has_data = death_emptiness_check(clean_death)
    
    if has_data:
        execute_sql_query(clean_death)
        clean_tmp_death_files(load_death, clean_death)

    # Plant data path
    # Ensure thermal is clean before creating table (as per dependency: import_nuclear -> import_thermal -> create_table)
    nuc_clean = f_nuc.result()
    thm_clean = import_thermal_clean_data(f_nuc.result()) # Sequential dependency
    
    pp_table = execute_sql_query("dags/sql/create_power_plant_table.sql")
    plant_sql = create_plant_persist_sql_query(thm_clean, nuc_clean)
    execute_sql_query(plant_sql)

# --- Main Flow ---

@flow(name="global_dag")
def global_dag():
    """
    Government Data Integration Pipeline
    Schedule: Manual (Deployment scheduling can be configured via Prefect Cloud/Server)
    """
    # Start Global
    ingestion_outputs = ingestion_pipeline()
    
    # Staging Pipeline
    staging_pipeline(ingestion_outputs)
    
    # End Global
    print("Global DAG completed successfully.")

if __name__ == "__main__":
    global_dag()