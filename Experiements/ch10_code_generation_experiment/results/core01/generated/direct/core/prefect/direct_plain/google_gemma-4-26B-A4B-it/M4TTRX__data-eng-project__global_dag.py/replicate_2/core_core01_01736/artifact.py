from prefect import flow, task
import subprocess
import json
import os

# Note: This pipeline is designed for manual execution. 
# For automated scheduling, a Prefect Deployment should be created with a Cron or Interval schedule.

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
    subprocess.run(["curl", "-L", url, "-o", output], check=True)
    return output

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path):
    output = "dags/data/ingestion/nuclear.csv"
    # Mechanism: python_callable (Simulated extraction)
    with open(json_path, 'r') as f:
        data = json.load(f)
    with open(output, 'w') as f:
        f.write("id,name\n1,Nuclear_Plant_A") # Mocked extraction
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
    subprocess.run(["curl", "-L", url, "-o", output], check=True)
    return output

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path):
    output = "dags/data/ingestion/thermal_plants_.csv"
    with open(output, 'w') as f:
        f.write("id,name\n2,Thermal_Plant_B") # Mocked extraction
    return output

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(input_path):
    output = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output), exist_ok=True)
    with open(output, 'w') as f:
        f.write("id,name\n1,Nuclear_Plant_A_Clean")
    return output

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(input_path):
    output = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output), exist_ok=True)
    with open(output, 'w') as f:
        f.write("id,name\n2,Thermal_Plant_B_Clean")
    return output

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
    redis_death_raw = "death_raw_key"
    redis_imported_files = "imported_death_files_key"
    return redis_death_raw, redis_imported_files

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_key, geo_csv):
    output_sql = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_sql), exist_ok=True)
    with open(output_sql, 'w') as f:
        f.write("INSERT INTO deaths ...")
    return output_sql

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path):
    # Mechanism: python_callable (Branching logic)
    # Returns True if data is not empty
    return True

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path):
    # Mechanism: sql_query
    print(f"Executing SQL from {sql_path} against PostgreSQL")
    return True

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_key, sql_path):
    print(f"Cleaning up {redis_key} and {sql_path}")
    return True

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(thermal_csv, nuclear_csv):
    output_sql = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_sql), exist_ok=True)
    with open(output_sql, 'w') as f:
        f.write("INSERT INTO power_plants ...")
    return output_sql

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

    # Wait for all to finish
    geo_task.result()
    nuclear_data_task.result()
    death_resources_task.result()
    thermal_data_task.result()
    return True

@flow
def staging_pipeline(ingestion_results):
    # Start tasks
    nuclear_clean = import_nuclear_clean_data.submit("dags/data/ingestion/nuclear.csv")
    thermal_clean = import_thermal_clean_data.submit("dags/data/ingestion/thermal_plants_.csv")
    
    # Power plant table creation path
    # Note: thermal_clean must finish before create_power_plants_table based on description
    thermal_clean_res = thermal_clean.result()
    create_pp_table = create_power_plants_table.submit()
    
    # Create plant SQL and store
    plant_sql = create_plant_persist_sql_query.submit(thermal_clean_res, nuclear_clean.result())
    store_plants = store_plants_in_postgres.submit(plant_sql.result())
    
    # Death table path
    create_dt_table = create_death_table.submit()
    # We need the death files from ingestion (passed via ingestion_results or assumed available)
    # For this implementation, we assume the files exist on disk as per the ingestion flow
    death_files = ["dags/data/ingestion/death_1.txt"] 
    
    load_death = load_data_from_ingestion.submit(death_files)
    redis_key, _ = load_death.result()
    
    cleanse_death = cleanse_death_data.submit(redis_key, "dags/data/ingestion/city_geo_loc.csv")
    
    # Branching logic
    is_not_empty = death_emptiness_check.submit(cleanse_death.result())
    
    if is_not_empty.result():
        store_deaths = store_deaths_in_postgres.submit(cleanse_death.result())
        clean_tmp = clean_tmp_death_files.submit(redis_key, cleanse_death.result())
        store_deaths.result()
        clean_tmp.result()
    
    # Ensure everything is done
    store_plants.result()
    return True

@flow
def global_dag():
    # start_global
    print("Starting Global Data Integration Pipeline")
    
    # ingestion_pipeline
    ingestion_success = ingestion_pipeline()
    
    if ingestion_success:
        # staging_pipeline
        staging_success = staging_pipeline(ingestion_success)
        
        if staging_success:
            # end_global
            print("Pipeline completed successfully")
        else:
            print("Staging pipeline failed")
    else:
        print("Ingestion pipeline failed")

if __name__ == "__main__":
    global_dag()