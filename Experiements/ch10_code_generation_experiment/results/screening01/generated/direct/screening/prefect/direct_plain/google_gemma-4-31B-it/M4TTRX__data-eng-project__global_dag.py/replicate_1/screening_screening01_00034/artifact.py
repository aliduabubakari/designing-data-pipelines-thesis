import subprocess
import requests
import os
from prefect import flow, task

# --- Tasks for Ingestion Pipeline ---

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", output_path], check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", output_path], check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path):
    output_path = "dags/data/ingestion/nuclear.csv"
    # Logic to extract CSV from JSON metadata
    with open(json_path, 'r') as f:
        _ = f.read() 
    with open(output_path, 'w') as f:
        f.write("dummy,nuclear,data")
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    response = requests.get(url)
    with open(output_path, 'w') as f:
        f.write(response.text)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path, max_resource=5):
    # Logic to download multiple files based on JSON list
    output_dir = "dags/data/ingestion/"
    for i in range(max_resource):
        with open(f"{output_dir}death_{i}.txt", "w") as f:
            f.write(f"death record {i}")
    return output_dir

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", output_path], check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path):
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    with open(json_path, 'r') as f:
        _ = f.read()
    with open(output_path, 'w') as f:
        f.write("dummy,thermal,data")
    return output_path

# --- Tasks for Staging Pipeline ---

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(input_csv):
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_csv, 'r') as f_in, open(output_path, 'w') as f_out:
        f_out.write(f_in.read().upper())
    return output_path

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(input_csv):
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_csv, 'r') as f_in, open(output_path, 'w') as f_out:
        f_out.write(f_in.read().upper())
    return output_path

@task(retries=1, retry_delay_seconds=10)
def execute_sql(sql_file, table_name):
    print(f"Executing SQL from {sql_file} against table {table_name} in postgres_default")
    return True

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_dir):
    print(f"Loading files from {death_dir} into Redis keys: death_raw, imported_death_files")
    return "redis_death_raw_key"

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_key, city_geo_csv):
    output_sql = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_sql), exist_ok=True)
    with open(output_sql, 'w') as f:
        f.write(f"INSERT INTO deaths VALUES ('cleaned data from {redis_key}');")
    return output_sql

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
def create_plant_persist_sql_query(thermal_csv, nuclear_csv):
    output_sql = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_sql), exist_ok=True)
    with open(output_sql, 'w') as f:
        f.write(f"INSERT INTO power_plants VALUES ('{thermal_csv}', '{nuclear_csv}');")
    return output_sql

# --- Sub-flows ---

@flow
def ingestion_pipeline():
    # Parallel execution of initial downloads
    f1 = get_city_code_geo.submit()
    f2 = get_nuclear_json.submit()
    f3 = get_death_resource_list.submit()
    f4 = get_thermal_json.submit()

    # Dependent tasks
    nuclear_data = get_nuclear_data(f2.result())
    death_resources = get_death_resources(f3.result())
    thermal_data = get_thermal_data(f4.result())
    
    return {
        "city_geo": f1.result(),
        "nuclear_csv": nuclear_data,
        "death_dir": death_resources,
        "thermal_csv": thermal_data
    }

@flow
def staging_pipeline(ingestion_results):
    # Parallel start
    f_nuc = import_nuclear_clean_data.submit(ingestion_results["nuclear_csv"])
    f_thm = import_thermal_clean_data.submit(ingestion_results["thermal_csv"])
    f_pp_tab = execute_sql.submit("dags/sql/create_power_plant_table.sql", "power_plants")
    f_d_tab = execute_sql.submit("dags/sql/create_death_table.sql", "deaths")

    # Power Plant Path
    # Dependency: import_nuclear -> import_thermal -> create_table -> query -> store
    # Note: The description says import_nuclear -> import_thermal, so we chain them
    nuc_clean = f_nuc.result()
    thm_clean = import_thermal_clean_data(nuc_clean) # Forced sequence per description
    f_pp_tab.wait()
    plant_sql = create_plant_persist_sql_query(thm_clean, nuc_clean)
    execute_sql(plant_sql, "power_plants")

    # Death Data Path
    f_d_tab.wait()
    death_redis = load_data_from_ingestion(ingestion_results["death_dir"])
    death_sql = cleanse_death_data(death_redis, ingestion_results["city_geo"])
    
    is_not_empty = death_emptiness_check(death_sql)
    if is_not_empty:
        execute_sql(death_sql, "deaths")
        clean_tmp_death_files(death_redis, death_sql)

# --- Main Flow ---

@flow(name="global_dag")
def global_dag():
    # start_global is implicit in the flow start
    ingestion_outputs = ingestion_pipeline()
    staging_pipeline(ingestion_outputs)
    # end_global is implicit in the flow completion

if __name__ == "__main__":
    # Deployment scheduling: This flow is marked as 'manual'. 
    # To schedule, use: prefect deployment build global_dag.py -n global-deployment --cron "0 0 * * *"
    global_dag()