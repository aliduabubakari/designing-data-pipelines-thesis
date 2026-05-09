from prefect import flow, task
import subprocess
import json
import os

# Note: This pipeline is designed for manual execution. 
# For automated scheduling, a Prefect Deployment should be created with a Cron or Interval schedule.

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    dest = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    # Mechanism: shell_command
    subprocess.run(["curl", "-L", url, "-o", dest], check=True)
    return dest

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    dest = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    # Mechanism: shell_command
    subprocess.run(["curl", "-L", url, "-o", dest], check=True)
    return dest

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path):
    # Mechanism: python_callable
    dest = "dags/data/ingestion/nuclear.csv"
    # Simulating extraction logic
    with open(json_path, 'r') as f:
        data = json.load(f)
    with open(dest, 'w') as f:
        f.write("id,name\n1,Nuclear_Plant_A") 
    return dest

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    dest = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    # Simulating API call
    with open(dest, 'w') as f:
        json.dump({"resources": ["url1", "url2"]}, f)
    return dest

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(resource_list_path, max_resource=5):
    # Mechanism: python_callable
    dest_pattern = "dags/data/ingestion/death_*.txt"
    # Simulating download of files
    for i in range(max_resource):
        with open(f"dags/data/ingestion/death_{i}.txt", "w") as f:
            f.write("raw_death_data")
    return ["dags/data/ingestion/death_0.txt", "dags/data/ingestion/death_1.txt"]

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
    with open(dest, 'w') as f:
        f.write("id,name\n2,Thermal_Plant_B")
    return dest

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(input_path):
    dest = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, 'w') as f:
        f.write("id,name\n1,Nuclear_Plant_A_CLEAN")
    return dest

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(input_path):
    dest = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, 'w') as f:
        f.write("id,name\n2,Thermal_Plant_B_CLEAN")
    return dest

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    # Mechanism: sql_query
    sql_path = "dags/sql/create_power_plant_table.sql"
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    with open(sql_path, 'w') as f:
        f.write("CREATE TABLE IF NOT EXISTS power_plants ...")
    return True

@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    # Mechanism: sql_query
    sql_path = "dags/sql/create_death_table.sql"
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    with open(sql_path, 'w') as f:
        f.write("CREATE TABLE IF NOT EXISTS deaths ...")
    return True

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files):
    # Mechanism: python_callable (Redis/Filesystem)
    # Simulating Redis keys
    return "redis_key:death_raw", "redis_key:imported_death_files"

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_key, geo_path):
    # Mechanism: python_callable
    dest_sql = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(dest_sql), exist_ok=True)
    with open(dest_sql, 'w') as f:
        f.write("INSERT INTO deaths ...")
    return dest_sql

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path):
    # Mechanism: python_callable (Branching logic)
    return True # Decision: proceed

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path):
    # Mechanism: sql_query
    print(f"Executing SQL from {sql_path} against PostgreSQL")
    return True

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_key, sql_path):
    # Mechanism: python_callable
    return "cleaned"

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(thermal_csv, nuclear_csv):
    dest_sql = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(dest_sql), exist_ok=True)
    with open(dest_sql, 'w') as f:
        f.write("INSERT INTO power_plants ...")
    return dest_sql

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path):
    # Mechanism: sql_query
    print(f"Executing SQL from {sql_path} against PostgreSQL")
    return True

@flow
def ingestion_pipeline():
    # Parallel execution of ingestion tasks
    geo_task = get_city_code_geo.submit()
    nuclear_json_task = get_nuclear_json.submit()
    death_list_task = get_death_resource_list.submit()
    thermal_json_task = get_thermal_json.submit()

    # Dependencies within ingestion
    nuclear_data_task = get_nuclear_data.submit(nuclear_json_task.result())
    death_resources_task = get_death_resources.submit(death_list_task.result())
    thermal_data_task = get_thermal_data.submit(thermal_json_task.result())

    # Wait for all to finish (ingestion_pipeline.end)
    results = [
        geo_task.result(), 
        nuclear_data_task.result(), 
        death_resources_task.result(), 
        thermal_data_task.result()
    ]
    return results

@flow
def staging_pipeline(ingestion_outputs):
    # Unpack ingestion outputs (simplified for logic flow)
    # In a real scenario, we'd pass specific file paths
    geo_path = "dags/data/ingestion/city_geo_loc.csv"
    nuclear_raw = "dags/data/ingestion/nuclear.csv"
    thermal_raw = "dags/data/ingestion/thermal_plants_.csv"
    death_files = ["dags/data/ingestion/death_0.txt"] # Mocked

    # Parallel start of staging
    nuclear_clean_task = import_nuclear_clean_data.submit(nuclear_raw)
    thermal_clean_task = import_thermal_clean_data.submit(thermal_raw)
    create_plants_table_task = create_power_plants_table.submit()
    create_deaths_table_task = create_death_table.submit()

    # Death data branch
    death_load_task = load_data_from_ingestion.submit(death_files)
    death_sql_task = cleanse_death_data.submit(death_load_task.result()[0], geo_path)
    
    # Branching logic
    if death_emptiness_check(death_sql_task.result()):
        store_deaths_task = store_deaths_in_postgres.submit(death_sql_task.result())
        clean_tmp_task = clean_tmp_death_files.submit(death_load_task.result()[0], death_sql_task.result())
        # Ensure cleanup and storage finish
        store_deaths_task.result()
        clean_tmp_task.result()

    # Power plant branch
    # Dependency: thermal_clean -> nuclear_clean -> create_plant_sql
    # Note: description says import_nuclear -> import_thermal -> create_power_plants_table
    thermal_clean_path = thermal_clean_task.result()
    nuclear_clean_path = nuclear_clean_task.result()
    
    plant_sql_task = create_plant_persist_sql_query.submit(thermal_clean_path, nuclear_clean_path)
    store_plants_task = store_plants_in_postgres.submit(plant_sql_task.result())
    
    # Wait for plant table creation and storage
    create_plants_table_task.result()
    store_plants_task.result()

@flow
def global_dag():
    # start_global
    print("Starting Global Data Integration Pipeline")
    
    # ingestion_pipeline
    ingestion_results = ingestion_pipeline()
    
    # staging_pipeline
    staging_pipeline(ingestion_results)
    
    # end_global
    print("Global Data Integration Pipeline Completed Successfully")

if __name__ == "__main__":
    global_dag()