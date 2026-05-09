from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import subprocess
import requests
import json
import os
import csv
import redis
import time


@task(retries=1, retry_delay_seconds=10)
def start_global():
    pass


@task(retries=1, retry_delay_seconds=10)
def end_global():
    pass


# Ingestion Pipeline Tasks
@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data():
    input_path = "dags/data/ingestion/nuclear_plants.json"
    output_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_path, "r") as f:
        data = json.load(f)
    # Assume first resource is the CSV
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format") == "csv":
            csv_url = resource.get("url")
            break
    if csv_url:
        subprocess.run(["curl", "-o", output_path, csv_url], check=True)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, "w") as f:
        json.dump(response.json(), f)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(max_resource=5):
    input_path = "dags/data/ingestion/death_resources.json"
    output_dir = "dags/data/ingestion/"
    os.makedirs(output_dir, exist_ok=True)
    with open(input_path, "r") as f:
        data = json.load(f)
    resources = data.get("resources", [])[:max_resource]
    for i, resource in enumerate(resources):
        if resource.get("format") == "txt":
            url = resource.get("url")
            if url:
                output_path = os.path.join(output_dir, f"death_{i}.txt")
                response = requests.get(url)
                response.raise_for_status()
                with open(output_path, "w") as f:
                    f.write(response.text)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data():
    input_path = "dags/data/ingestion/thermal_plants.json"
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_path, "r") as f:
        data = json.load(f)
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format") == "csv":
            csv_url = resource.get("url")
            break
    if csv_url:
        subprocess.run(["curl", "-o", output_path, csv_url], check=True)


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data():
    input_path = "dags/data/ingestion/nuclear.csv"
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    # Placeholder for actual cleaning logic
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        for row in reader:
            writer.writerow(row)


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data():
    input_path = "dags/data/ingestion/thermal_plants_.csv"
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    # Placeholder for actual cleaning logic
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        for row in reader:
            writer.writerow(row)


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    sql_file = "dags/sql/create_power_plant_table.sql"
    # In real use, this would connect to PostgreSQL and execute the SQL
    # For now, we assume the file exists and the table is created externally
    if not os.path.exists(sql_file):
        os.makedirs(os.path.dirname(sql_file), exist_ok=True)
        with open(sql_file, "w") as f:
            f.write(
                "CREATE TABLE IF NOT EXISTS power_plants (id SERIAL PRIMARY KEY, name TEXT);"
            )
    # Execute SQL here if DB connection is available


@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    sql_file = "dags/sql/create_death_table.sql"
    if not os.path.exists(sql_file):
        os.makedirs(os.path.dirname(sql_file), exist_ok=True)
        with open(sql_file, "w") as f:
            f.write(
                "CREATE TABLE IF NOT EXISTS deaths (id SERIAL PRIMARY KEY, name TEXT);"
            )
    # Execute SQL here if DB connection is available


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion():
    r = redis.Redis(host="redis", port=6379, db=0)
    death_files = [f for f in os.listdir("dags/data/ingestion/") if f.startswith("death_")]
    all_data = []
    imported_files = []
    for f in death_files:
        with open(os.path.join("dags/data/ingestion/", f), "r") as file:
            data = file.read()
            all_data.append(data)
            imported_files.append(f)
    r.set("death_raw", json.dumps(all_data))
    r.set("imported_death_files", json.dumps(imported_files))


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data():
    r = redis.Redis(host="redis", port=6379, db=0)
    death_raw = r.get("death_raw")
    if not death_raw:
        return
    data = json.loads(death_raw)
    city_geo_path = "dags/data/ingestion/city_geo_loc.csv"
    # Placeholder: use city_geo_loc to enrich data
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        for record in data:
            f.write(f"INSERT INTO deaths (name) VALUES ('{record}');\n")


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check():
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return True
    return False


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres():
    sql_path = "dags/sql/tmp/death_insert.sql"
    if not os.path.exists(sql_path):
        return
    # In real use, execute the SQL file against PostgreSQL
    pass


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    r = redis.Redis(host="redis", port=6379, db=0)
    r.delete("death_raw")
    r.delete("imported_death_files")
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path):
        os.remove(sql_path)


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query():
    nuclear_path = "dags/data/staging/nuclear_clean_datas.csv"
    thermal_path = "dags/data/staging/thermal_plants_clean.csv"
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        # Placeholder: read CSVs and generate INSERT statements
        f.write("INSERT INTO power_plants (name) VALUES ('Nuclear Plant 1');\n")
        f.write("INSERT INTO power_plants (name) VALUES ('Thermal Plant 1');\n")


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres():
    sql_path = "dags/sql/tmp/plant_insert.sql"
    if not os.path.exists(sql_path):
        return
    # In real use, execute the SQL file against PostgreSQL
    pass


@flow
def ingestion_pipeline():
    start = start_global.submit()
    t1 = get_city_code_geo.submit(wait_for=[start])
    t2 = get_nuclear_json.submit(wait_for=[start])
    t3 = get_death_resource_list.submit(wait_for=[start])
    t4 = get_thermal_json.submit(wait_for=[start])

    t5 = get_nuclear_data.submit(wait_for=[t2])
    t6 = get_death_resources.submit(wait_for=[t3])
    t7 = get_thermal_data.submit(wait_for=[t4])

    # Wait for all ingestion tasks
    end = end_global.submit(wait_for=[t1, t5, t6, t7])
    return end


@flow
def staging_pipeline():
    start = start_global.submit()

    t1 = import_nuclear_clean_data.submit(wait_for=[start])
    t2 = import_thermal_clean_data.submit(wait_for=[t1])
    t3 = create_power_plants_table.submit(wait_for=[t2])
    t4 = create_death_table.submit(wait_for=[start])

    t5 = load_data_from_ingestion.submit(wait_for=[t4])
    t6 = cleanse_death_data.submit(wait_for=[t5])
    t7 = death_emptiness_check.submit(wait_for=[t6])

    # Conditional branch for death data
    store_deaths_future = store_deaths_in_postgres.submit(wait_for=[t7])
    clean_tmp_future = clean_tmp_death_files.submit(wait_for=[store_deaths_future])

    t8 = create_plant_persist_sql_query.submit(wait_for=[t3])
    t9 = store_plants_in_postgres.submit(wait_for=[t8])

    # Wait for all staging paths
    staging_end = end_global.submit(wait_for=[clean_tmp_future, t9])
    return staging_end


@flow
def global_dag():
    # Top-level flow
    ingestion_done = ingestion_pipeline()
    staging_done = staging_pipeline(wait_for=[ingestion_done])
    end_global(wait_for=[staging_done])


if __name__ == "__main__":
    global_dag()
    # For scheduling, deploy with: prefect deployment build ... --cron "..."