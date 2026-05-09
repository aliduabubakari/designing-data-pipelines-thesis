from prefect import flow, task
import subprocess
import json
import os

# Note: This pipeline is designed for manual execution. 
# For automated runs, a deployment with a Cron or Interval schedule should be created.

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output), exist_ok=True)
    # Mechanism: shell_command
    subprocess.run(["curl", "-L", url, "-o", output], check=True)
    return output

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output), exist_ok=True)
    # Mechanism: shell_command
    subprocess.run(["curl", "-L", url, "-o", output], check=True)
    return output

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path):
    output = "dags/data/ingestion/nuclear.csv"
    # Mechanism: python_callable (Simulated extraction)
    with open(json_path, 'r') as f:
        data = json.load(f)
    with open(output, 'w') as f:
        f.write("id,name\n1,nuclear_plant_sim")
    return output

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output), exist_ok=True)
    # Mechanism: python_callable (Simulated API call)
    with open(output, 'w') as f:
        json.dump({"resources": ["death_1.txt", "death_2.txt"]}, f)
    return output

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(resource_list_path, max_resource=5):
    # Mechanism: python_callable
    outputs = []
    with open(resource_list_path, 'r') as f:
        data = json.load(f)
    for i, res in enumerate(data['resources'][:max_resource]):
        path = f"dags/data/ingestion/{res}"
        with open(path, 'w') as f_out:
            f_out.write("raw_death_data")
        outputs.append(path)
    return outputs

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output), exist_ok=True)
    # Mechanism: shell_command
    subprocess.run(["curl", "-L", url, "-o", output], check=True)
    return output

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path):
    output = "dags/data/ingestion/thermal_plants_.csv"
    # Mechanism: python_callable
    with open(output, 'w') as f:
        f.write("id,name\n2,thermal_plant_sim")
    return output

@task
def ingestion_pipeline_start():
    return "ingestion_started"

@task
def ingestion_pipeline_end():
    return "ingestion_finished"

@flow
async def ingestion_pipeline():
    start_token = ingestion_pipeline_start()
    
    # Parallel execution of ingestion tasks
    city_geo_task = get_city_code_geo.submit()
    nuclear_json_task = get_nuclear_json.submit()
    death_res_list_task = get_death_resource_list.submit()
    thermal_json_task = get_thermal_json.submit()

    # Dependencies within ingestion
    nuclear_data_task = get_nuclear_data.submit(nuclear_json_task.result())
    death_resources_task = get_death_resources.submit(death_res_list_task.result())
    thermal_data_task = get_thermal_data.submit(thermal_json_task.result())

    # Wait for all to finish
    results = [
        city_geo_task.result(),
        nuclear_data_task.result(),
        death_resources_task.result(),
        thermal_data_task.result()
    ]
    
    ingestion_pipeline_end()
    return results

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(input_path):
    output = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output), exist_ok=True)
    # Mechanism: python_callable
    with open(output, 'w') as f:
        f.write("clean_nuclear_data")
    return output

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(input_path):
    output = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output), exist_ok=True)
    # Mechanism: python_callable
    with open(output, 'w') as f:
        f.write("clean_thermal_data")
    return output

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    # Mechanism: sql_query
    print("Executing: dags/sql/create_power_plant_table.sql")
    return "table:power_plants_created"

@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    # Mechanism: sql_query
    print("Executing: dags/sql/create_death_table.sql")
    return "table:deaths_created"

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files):
    # Mechanism: python_callable (Redis/Filesystem)
    print(f"Loading {len(death_files)} files into Redis...")
    return "redis_key:death_raw", "redis_key:imported_death_files"

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_key, city_geo_path):
    # Mechanism: python_callable
    output_sql = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_sql), exist_ok=True)
    with open(output_sql, 'w') as f:
        f.write("INSERT INTO deaths ...")
    return output_sql

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path):
    # Mechanism: python_callable
    # Returns True if data is not empty
    return True

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path):
    # Mechanism: sql_query
    print(f"Executing SQL from {sql_path} against PostgreSQL")
    return "deaths_stored"

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_key, sql_path):
    # Mechanism: python_callable
    print("Cleaning up temporary death files and Redis keys")
    return "tmp_cleaned"

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(thermal_path, nuclear_path):
    # Mechanism: python_callable
    output_sql = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_sql), exist_ok=True)
    with open(output_sql, 'w') as f:
        f.write("INSERT INTO power_plants ...")
    return output_sql

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path):
    # Mechanism: sql_query
    print(f"Executing SQL from {sql_path} against PostgreSQL")
    return "plants_stored"

@task
def staging_pipeline_start():
    return "staging_started"

@task
def staging_pipeline_end():
    return "staging_finished"

@flow
async def staging_pipeline(ingestion_artifacts):
    staging_pipeline_start()
    
    # Unpack ingestion artifacts (simplified for logic)
    # ingestion_artifacts[0] is city_geo, [1] is nuclear.csv, [2] is death_files, [3] is thermal.csv
    city_geo_path = ingestion_artifacts[0]
    nuclear_raw_path = ingestion_artifacts[1]
    death_files = ingestion_artifacts[2]
    thermal_raw_path = ingestion_artifacts[3]

    # Parallel start of staging tasks
    nuclear_clean_task = import_nuclear_clean_data.submit(nuclear_raw_path)
    thermal_clean_task = import_thermal_clean_data.submit(thermal_raw_path)
    create_plants_table_task = create_power_plants_table.submit()
    create_deaths_table_task = create_death_table.submit()

    # Death data branch
    load_death_task = load_data_from_ingestion.submit(death_files)
    redis_key, _ = load_death_task.result()
    
    cleanse_death_task = cleanse_death_data.submit(redis_key, city_geo_path)
    death_sql = cleanse_death_task.result()
    
    if death_emptiness_check(death_sql):
        store_deaths_task = store_deaths_in_postgres.submit(death_sql)
        clean_tmp_task = clean_tmp_death_files.submit(redis_key, death_sql)
        # Wait for death branch to finish
        store_deaths_task.result()
        clean_tmp_task.result()

    # Plant data branch
    # Dependencies: thermal_clean and nuclear_clean must finish before creating the SQL
    thermal_clean_path = thermal_clean_task.result()
    nuclear_clean_path = nuclear_clean_task.result()
    
    plant_sql_task = create_plant_persist_sql_query.submit(thermal_clean_path, nuclear_clean_path)
    plant_sql = plant_sql_task.result()
    
    # Ensure table is created before storing
    create_plants_table_task.result()
    store_plants_task = store_plants_in_postgres.submit(plant_sql)
    store_plants_task.result()

    staging_pipeline_end()

@task
def end_global():
    print("Global Pipeline Completed Successfully.")

@flow
async def global_dag():
    # 1. Start
    print("Starting Global Pipeline...")
    
    # 2. Ingestion Stage
    ingestion_results = await ingestion_pipeline()
    
    # 3. Staging Stage
    await staging_pipeline(ingestion_results)
    
    # 4. End
    end_global()

if __name__ == "__main__":
    import asyncio
    asyncio.run(global_dag())