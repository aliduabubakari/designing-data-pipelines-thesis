import subprocess
import requests
import os
from prefect import flow, task

# --- Constants ---
INGESTION_DIR = "dags/data/ingestion"
STAGING_DIR = "dags/data/staging"
SQL_DIR = "dags/sql/tmp"
CITY_GEO_URL = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
NUCLEAR_JSON_URL = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
THERMAL_JSON_URL = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
DEATH_RESOURCE_URL = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"

# Ensure directories exist
for d in [INGESTION_DIR, STAGING_DIR, SQL_DIR]:
    os.makedirs(d, exist_ok=True)

# --- Ingestion Tasks ---

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    path = f"{INGESTION_DIR}/city_geo_loc.csv"
    subprocess.run(["curl", "-L", CITY_GEO_URL, "-o", path], check=True)
    return path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    path = f"{INGESTION_DIR}/nuclear_plants.json"
    subprocess.run(["curl", "-L", NUCLEAR_JSON_URL, "-o", path], check=True)
    return path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path):
    output_path = f"{INGESTION_DIR}/nuclear.csv"
    # Logic to extract CSV from JSON metadata
    with open(output_path, "w") as f:
        f.write("nuclear_data_placeholder")
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    path = f"{INGESTION_DIR}/death_resources.json"
    response = requests.get(DEATH_RESOURCE_URL)
    with open(path, "w") as f:
        f.write(response.text)
    return path

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path, max_resource=5):
    # Logic to download multiple files based on JSON list
    output_pattern = f"{INGESTION_DIR}/death_*.txt"
    with open(f"{INGESTION_DIR}/death_1.txt", "w") as f:
        f.write("death_data_placeholder")
    return output_pattern

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    path = f"{INGESTION_DIR}/thermal_plants.json"
    subprocess.run(["curl", "-L", THERMAL_JSON_URL, "-o", path], check=True)
    return path

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path):
    output_path = f"{INGESTION_DIR}/thermal_plants_.csv"
    # Logic to extract CSV from JSON metadata
    with open(output_path, "w") as f:
        f.write("thermal_data_placeholder")
    return output_path

# --- Staging Tasks ---

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(raw_path):
    output_path = f"{STAGING_DIR}/nuclear_clean_datas.csv"
    with open(output_path, "w") as f:
        f.write("cleaned_nuclear_data")
    return output_path

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(raw_path):
    output_path = f"{STAGING_DIR}/thermal_plants_clean.csv"
    with open(output_path, "w") as f:
        f.write("cleaned_thermal_data")
    return output_path

@task(retries=1, retry_delay_seconds=10)
def execute_sql_query(sql_file):
    # Mocking PostgreSQL execution
    print(f"Executing SQL from {sql_file} against postgres_default")
    return True

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files):
    # Mocking Redis interaction
    print(f"Loading {death_files} into Redis keys: death_raw, imported_death_files")
    return "redis_death_raw_key"

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_key, city_geo_path):
    output_path = f"{SQL_DIR}/death_insert.sql"
    with open(output_path, "w") as f:
        f.write("INSERT INTO deaths ...")
    return output_path

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path):
    # Check if file is empty or contains no data
    with open(sql_path, "r") as f:
        content = f.read()
    return len(content) > 0

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_key, sql_path):
    print(f"Cleaning up Redis {redis_key} and file {sql_path}")
    return True

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(thermal_clean, nuclear_clean):
    output_path = f"{SQL_DIR}/plant_insert.sql"
    with open(output_path, "w") as f:
        f.write("INSERT INTO power_plants ...")
    return output_path

# --- Sub-Flows ---

@flow
def ingestion_pipeline():
    # Parallel execution of initial downloads
    f1 = get_city_code_geo.submit()
    f2 = get_nuclear_json.submit()
    f3 = get_death_resource_list.submit()
    f4 = get_thermal_json.submit()

    # Dependent data extraction
    nuclear_csv = get_nuclear_data.submit(f2)
    death_files = get_death_resources.submit(f3)
    thermal_csv = get_thermal_data.submit(f4)

    return {
        "city_geo": f1.result(),
        "nuclear_csv": nuclear_csv.result(),
        "death_files": death_files.result(),
        "thermal_csv": thermal_csv.result()
    }

@flow
def staging_pipeline(ingestion_results):
    # Parallel start tasks
    f_nuc_clean = import_nuclear_clean_data.submit(ingestion_results["nuclear_csv"])
    f_thm_clean = import_thermal_clean_data.submit(ingestion_results["thermal_csv"])
    f_create_plant_tbl = execute_sql_query.submit("dags/sql/create_power_plant_table.sql")
    f_create_death_tbl = execute_sql_query.submit("dags/sql/create_death_table.sql")

    # Death data path
    death_redis = load_data_from_ingestion.submit(ingestion_results["death_files"], wait_for=[f_create_death_tbl])
    death_sql = cleanse_death_data.submit(death_redis, ingestion_results["city_geo"])
    has_data = death_emptiness_check.submit(death_sql)

    if has_data.result():
        execute_sql_query.submit("dags/sql/tmp/death_insert.sql")
        clean_tmp_death_files.submit(death_redis, death_sql)
    
    # Plant data path
    # Dependency: import_nuclear -> import_thermal -> create_table -> generate_sql -> store
    # Note: The description implies a chain for plants
    nuc_res = f_nuc_clean.result()
    thm_res = import_thermal_clean_data.submit(ingestion_results["thermal_csv"], wait_for=[f_nuc_clean])
    
    plant_tbl = execute_sql_query.submit("dags/sql/create_power_plant_table.sql", wait_for=[thm_res])
    plant_sql = create_plant_persist_sql_query.submit(thm_res.result(), nuc_res, wait_for=[plant_tbl])
    execute_sql_query.submit(f"{SQL_DIR}/plant_insert.sql", wait_for=[plant_sql])

# --- Main Flow ---

@flow(name="global_dag")
def global_dag():
    # start_global
    print("Starting Global Pipeline...")
    
    # Ingestion Stage
    ingestion_data = ingestion_pipeline()
    
    # Staging Stage
    staging_pipeline(ingestion_data)
    
    # end_global
    print("Global Pipeline Completed.")

if __name__ == "__main__":
    # Manual schedule: This flow is intended to be triggered manually or via a Prefect Deployment.
    # To schedule, use: prefect deployment build global_dag.py -n global-deployment --cron "0 0 * * *"
    global_dag()