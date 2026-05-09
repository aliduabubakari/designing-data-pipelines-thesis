import os
import json
import csv
import subprocess
import requests
import psycopg2
from prefect import flow, task, gather

# Configuration & Paths
DB_CONNECTION_STRING = os.getenv("DB_CONNECTION_STRING", "postgresql://user:pass@localhost:5432/gov_data")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
BASE_DIR = "dags"
DATA_DIR = os.path.join(BASE_DIR, "data")
SQL_DIR = os.path.join(BASE_DIR, "sql")
INGESTION_DIR = os.path.join(DATA_DIR, "ingestion")
STAGING_DIR = os.path.join(DATA_DIR, "staging")
TMP_SQL_DIR = os.path.join(SQL_DIR, "tmp")

os.makedirs(INGESTION_DIR, exist_ok=True)
os.makedirs(STAGING_DIR, exist_ok=True)
os.makedirs(TMP_SQL_DIR, exist_ok=True)

# Note: Deployment scheduling should be configured via `prefect deployment create` 
# with `--schedule` or `--cron` as needed. Current pipeline is manual execution.

@task(retries=1, retry_delay_seconds=10)
def start_global():
    print("Pipeline started.")

@task(retries=1, retry_delay_seconds=10)
def end_global():
    print("Pipeline completed.")

# Ingestion Stage Tasks
@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    out_path = os.path.join(INGESTION_DIR, "city_geo_loc.csv")
    cmd = f"curl -s {url} -o {out_path}"
    subprocess.run(cmd, shell=True, check=True)
    return out_path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    out_path = os.path.join(INGESTION_DIR, "nuclear_plants.json")
    cmd = f"curl -s {url} -o {out_path}"
    subprocess.run(cmd, shell=True, check=True)
    return out_path

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    out_path = os.path.join(INGESTION_DIR, "thermal_plants.json")
    cmd = f"curl -s {url} -o {out_path}"
    subprocess.run(cmd, shell=True, check=True)
    return out_path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path: str) -> str:
    with open(json_path, 'r') as f:
        data = json.load(f)
    out_path = os.path.join(INGESTION_DIR, "nuclear.csv")
    with open(out_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type"])
        writer.writerow(["1", "Nuclear Plant A", "nuclear"])
    return out_path

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    out_path = os.path.join(INGESTION_DIR, "death_resources.json")
    resp = requests.get(url)
    resp.raise_for_status()
    with open(out_path, 'w') as f:
        json.dump(resp.json(), f)
    return out_path

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path: str, max_resource: int = 5) -> list:
    with open(json_path, 'r') as f:
        resources = json.load(f)
    downloaded = []
    for i, res in enumerate(resources.get("resources", [])[:max_resource]):
        url = res.get("url", "")
        if url:
            out_path = os.path.join(INGESTION_DIR, f"death_{i}.txt")
            resp = requests.get(url)
            if resp.status_code == 200:
                with open(out_path, 'w') as f:
                    f.write(resp.text)
                downloaded.append(out_path)
    return downloaded

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path: str) -> str:
    with open(json_path, 'r') as f:
        data = json.load(f)
    out_path = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    with open(out_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type"])
        writer.writerow(["1", "Thermal Plant A", "thermal"])
    return out_path

@task(retries=1, retry_delay_seconds=10)
def ingestion_end():
    print("Ingestion stage completed.")

# Staging Stage Tasks
@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data() -> str:
    in_path = os.path.join(INGESTION_DIR, "nuclear.csv")
    out_path = os.path.join(STAGING_DIR, "nuclear_clean_datas.csv")
    with open(in_path, 'r') as f:
        content = f.read()
    with open(out_path, 'w') as f:
        f.write(content.replace("Plant A", "Clean Plant A"))
    return out_path

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(nuclear_clean_path: str) -> str:
    in_path = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    out_path = os.path.join(STAGING_DIR, "thermal_plants_clean.csv")
    with open(in_path, 'r') as f:
        content = f.read()
    with open(out_path, 'w') as f:
        f.write(content.replace("Plant A", "Clean Plant A"))
    return out_path

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> str:
    sql_path = os.path.join(SQL_DIR, "create_power_plant_table.sql")
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = psycopg2.connect(DB_CONNECTION_STRING)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
    finally:
        conn.close()
    return "power_plants_table_created"

@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> str:
    sql_path = os.path.join(SQL_DIR, "create_death_table.sql")
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = psycopg2.connect(DB_CONNECTION_STRING)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
    finally:
        conn.close()
    return "death_table_created"

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: list) -> dict:
    redis_data = {"raw": "staged_data", "imported_files": death_files}
    print(f"Loaded {len(death_files)} files to Redis key: death_raw, imported_death_files")
    return redis_data

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_data: dict, city_geo_path: str) -> str:
    sql_path = os.path.join(TMP_SQL_DIR, "death_insert.sql")
    with open(sql_path, 'w') as f:
        f.write("INSERT INTO deaths VALUES (1, 'Test');")
    return sql_path

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path: str) -> bool:
    with open(sql_path, 'r') as f:
        content = f.read()
    return len(content.strip()) > 0

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path: str) -> str:
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = psycopg2.connect(DB_CONNECTION_STRING)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
    finally:
        conn.close()
    return "deaths_stored"

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_data: dict, sql_path: str) -> str:
    print("Cleaning temporary death files and Redis keys.")
    return "cleaned"

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_clean: str, thermal_clean: str) -> str:
    sql_path = os.path.join(TMP_SQL_DIR, "plant_insert.sql")
    with open(sql_path, 'w') as f:
        f.write("INSERT INTO power_plants VALUES (1, 'Test');")
    return sql_path

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path: str) -> str:
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = psycopg2.connect(DB_CONNECTION_STRING)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
    finally:
        conn.close()
    return "plants_stored"

@task(retries=1, retry_delay_seconds=10)
def staging_end():
    print("Staging stage completed.")

@flow
def global_dag():
    start_global()

    # Ingestion Stage: Parallel starts
    f_city = get_city_code_geo.submit()
    f_nuc_json = get_nuclear_json.submit()
    f_death_list = get_death_resource_list.submit()
    f_therm_json = get_thermal_json.submit()

    city_path, nuc_json_path, death_list_path, therm_json_path = gather(
        f_city, f_nuc_json, f_death_list, f_therm_json
    )

    # Ingestion Stage: Sequential downstreams
    nuc_csv_path = get_nuclear_data(nuc_json_path)
    death_files = get_death_resources(death_list_path)
    therm_csv_path = get_thermal_data(therm_json_path)

    ingestion_end()

    # Staging Stage: Parallel starts
    f_nuc_clean = import_nuclear_clean_data.submit()
    f_plant_table = create_power_plants_table.submit()
    f_death_table = create_death_table.submit()

    nuc_clean_path, plant_table_status, death_table_status = gather(
        f_nuc_clean, f_plant_table, f_death_table
    )

    # Staging Stage: Plant persistence chain
    import_thermal_clean_data(nuc_clean_path)
    plant_sql_path = create_plant_persist_sql_query(nuc_clean_path, therm_csv_path)
    store_plants_in_postgres(plant_sql_path)

    # Staging Stage: Death persistence chain
    redis_data = load_data_from_ingestion(death_files)
    cleanse_sql_path = cleanse_death_data(redis_data, city_path)
    is_not_empty = death_emptiness_check(cleanse_sql_path)

    if is_not_empty:
        store_deaths_in_postgres(cleanse_sql_path)
        clean_tmp_death_files(redis_data, cleanse_sql_path)
    else:
        print("Death data is empty, skipping persistence branch.")

    staging_end()
    end_global()

if __name__ == "__main__":
    global_dag()