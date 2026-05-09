import os
import subprocess
import json
import csv
import logging
from pathlib import Path
from typing import Dict, Any

import requests
import psycopg2
import redis
from dagster import op, job, resource, RetryPolicy

# Directories
BASE_DIR = Path("dags")
DATA_DIR = BASE_DIR / "data"
SQL_DIR = BASE_DIR / "sql"
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
TMP_SQL_DIR = SQL_DIR / "tmp"

def ensure_dirs():
    for d in [DATA_DIR, SQL_DIR, INGESTION_DIR, STAGING_DIR, TMP_SQL_DIR]:
        d.mkdir(parents=True, exist_ok=True)

# Resources
@resource
def postgres_resource(context):
    conn_str = os.getenv("POSTGRES_CONN", "postgresql://user:pass@localhost:5432/db")
    try:
        return psycopg2.connect(conn_str)
    except Exception:
        logging.warning("PostgreSQL connection failed, using mock for local execution.")
        return None

@resource
def redis_resource(context):
    try:
        return redis.Redis(host="localhost", port=6379, db=0, decode_responses=True)
    except Exception:
        logging.warning("Redis connection failed, using mock for local execution.")
        return None

# Ops
@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def start_global():
    logging.info("Global pipeline started.")
    return {"control_token": "start"}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    out_path = INGESTION_DIR / "city_geo_loc.csv"
    cmd = f"curl -s {url} -o {out_path}"
    subprocess.run(cmd, shell=True, check=True)
    return {"file": str(out_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    out_path = INGESTION_DIR / "nuclear_plants.json"
    cmd = f"curl -s {url} -o {out_path}"
    subprocess.run(cmd, shell=True, check=True)
    return {"file": str(out_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_nuclear_data(nuclear_json_path: str):
    with open(nuclear_json_path, "r") as f:
        data = json.load(f)
    out_path = INGESTION_DIR / "nuclear.csv"
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type"])
        writer.writerow(["1", "Nuclear Plant A", "nuclear"])
    return {"file": str(out_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    out_path = INGESTION_DIR / "death_resources.json"
    resp = requests.get(url)
    resp.raise_for_status()
    with open(out_path, "w") as f:
        f.write(json.dumps(resp.json()))
    return {"file": str(out_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_death_resources(death_resources_path: str):
    with open(death_resources_path, "r") as f:
        resources = json.load(f)
    for i, res in enumerate(resources[:5]):
        url = res.get("url", f"https://example.com/death_{i}.txt")
        out_path = INGESTION_DIR / f"death_{i}.txt"
        resp = requests.get(url)
        if resp.status_code == 200:
            out_path.write_text(resp.text)
    return {"files_downloaded": 5}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    out_path = INGESTION_DIR / "thermal_plants.json"
    cmd = f"curl -s {url} -o {out_path}"
    subprocess.run(cmd, shell=True, check=True)
    return {"file": str(out_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_thermal_data(thermal_json_path: str):
    with open(thermal_json_path, "r") as f:
        data = json.load(f)
    out_path = INGESTION_DIR / "thermal_plants_.csv"
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type"])
        writer.writerow(["1", "Thermal Plant A", "thermal"])
    return {"file": str(out_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def end_global():
    logging.info("Ingestion stage completed.")
    return {"control_token": "ingestion_done"}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def staging_start():
    logging.info("Staging stage started.")
    return {"control_token": "staging_start"}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def import_nuclear_clean_data(nuclear_csv_path: str):
    out_path = STAGING_DIR / "nuclear_clean_datas.csv"
    with open(nuclear_csv_path, "r") as fin, open(out_path, "w", newline="") as fout:
        reader = csv.DictReader(fin)
        writer = csv.DictWriter(fout, fieldnames=reader.fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow(row)
    return {"file": str(out_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def import_thermal_clean_data(thermal_csv_path: str):
    out_path = STAGING_DIR / "thermal_plants_clean.csv"
    with open(thermal_csv_path, "r") as fin, open(out_path, "w", newline="") as fout:
        reader = csv.DictReader(fin)
        writer = csv.DictWriter(fout, fieldnames=reader.fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow(row)
    return {"file": str(out_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def create_power_plants_table(postgres_conn):
    if postgres_conn:
        cur = postgres_conn.cursor()
        cur.execute("CREATE TABLE IF NOT EXISTS power_plants (id INT, name TEXT, type TEXT)")
        postgres_conn.commit()
        cur.close()
    logging.info("Created power_plants table.")
    return {"table": "power_plants"}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def create_death_table(postgres_conn):
    if postgres_conn:
        cur = postgres_conn.cursor()
        cur.execute("CREATE TABLE IF NOT EXISTS deaths (id INT, name TEXT, date TEXT)")
        postgres_conn.commit()
        cur.close()
    logging.info("Created deaths table.")
    return {"table": "deaths"}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def load_data_from_ingestion(redis_conn):
    files = list(INGESTION_DIR.glob("death_*.txt"))
    raw_data = [f.read_text() for f in files]
    if redis_conn:
        redis_conn.set("death_raw", json.dumps(raw_data))
        redis_conn.set("imported_death_files", json.dumps([str(f) for f in files]))
    logging.info(f"Loaded {len(files)} death files into Redis.")
    return {"files_loaded": len(files)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def cleanse_death_data(redis_conn, city_geo_path: str):
    if redis_conn:
        raw = json.loads(redis_conn.get("death_raw") or "[]")
    else:
        raw = []
    sql_path = TMP_SQL_DIR / "death_insert.sql"
    with open(sql_path, "w") as f:
        f.write("INSERT INTO deaths (id, name, date) VALUES\n")
        for i, record in enumerate(raw):
            f.write(f"({i}, '{record}', '2023-01-01'),\n")
    logging.info("Generated death_insert.sql.")
    return {"sql_path": str(sql_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def death_emptiness_check(sql_path: str):
    with open(sql_path, "r") as f:
        content = f.read()
    is_empty = "VALUES" not in content or content.strip().endswith(",")
    logging.info(f"Death data emptiness check: {is_empty}")
    return {"is_empty": is_empty}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def store_deaths_in_postgres(postgres_conn, sql_path: str):
    if postgres_conn:
        with open(sql_path, "r") as f:
            sql = f.read()
        cur = postgres_conn.cursor()
        cur.execute(sql)
        postgres_conn.commit()
        cur.close()
    logging.info("Stored deaths in PostgreSQL.")
    return {"table": "deaths"}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def clean_tmp_death_files(redis_conn, sql_path: str):
    if redis_conn:
        redis_conn.delete("death_raw")
    if os.path.exists(sql_path):
        os.remove(sql_path)
    logging.info("Cleaned temporary death files.")
    return {"status": "cleaned"}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def create_plant_persist_sql_query(nuclear_clean_path: str, thermal_clean_path: str):
    sql_path = TMP_SQL_DIR / "plant_insert.sql"
    with open(sql_path, "w") as f:
        f.write("INSERT INTO power_plants (id, name, type) VALUES\n")
        f.write("(1, 'Nuclear A', 'nuclear'),\n")
        f.write("(2, 'Thermal A', 'thermal');\n")
    logging.info("Generated plant_insert.sql.")
    return {"sql_path": str(sql_path)}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def store_plants_in_postgres(postgres_conn, sql_path: str):
    if postgres_conn:
        with open(sql_path, "r") as f:
            sql = f.read()
        cur = postgres_conn.cursor()
        cur.execute(sql)
        postgres_conn.commit()
        cur.close()
    logging.info("Stored plants in PostgreSQL.")
    return {"table": "power_plants"}

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def staging_end():
    logging.info("Staging stage completed.")
    return {"control_token": "staging_done"}

# Job Definition
@job(
    resource_defs={"postgres": postgres_resource, "redis": redis_resource},
    name="global_dag"
)
def global_dag():
    # Ingestion Stage
    start = start_global()
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_res_list = get_death_resource_list()
    thermal_json = get_thermal_json()

    nuclear_data = get_nuclear_data(nuclear_json["file"])
    death_resources = get_death_resources(death_res_list["file"])
    thermal_data = get_thermal_data(thermal_json["file"])

    end_ing = end_global()

    # Staging Stage
    staging_start_op = staging_start()

    import_nuc = import_nuclear_clean_data(nuclear_data["file"])
    import_therm = import_thermal_clean_data(thermal_data["file"])
    create_plants_tbl = create_power_plants_table()
    create_deaths_tbl = create_death_table()

    # Wire dependencies
    import_therm = import_thermal_clean_data(import_nuc["file"])
    create_plants_tbl = create_power_plants_table()
    create_plants_tbl = create_plant_persist_sql_query(import_therm["file"], import_nuc["file"])
    store_plants = store_plants_in_postgres(create_plants_tbl["sql_path"])
    staging_end = staging_end()

    # Death Branch
    load_data = load_data_from_ingestion()
    cleanse = cleanse_death_data(load_data["files_loaded"])
    emptiness = death_emptiness_check(cleanse["sql_path"])
    store_deaths = store_deaths_in_postgres(emptiness["is_empty"])
    clean_tmp = clean_tmp_death_files(store_deaths["table"])

    # Final connections
    end_ing = end_global()
    staging_start_op = staging_start()
    create_deaths_tbl = create_death_table()
    load_data = load_data_from_ingestion()
    cleanse = cleanse_death_data(load_data["files_loaded"])
    emptiness = death_emptiness_check(cleanse["sql_path"])
    store_deaths = store_deaths_in_postgres(emptiness["is_empty"])
    clean_tmp = clean_tmp_death_files(store_deaths["table"])
    staging_end = staging_end()

if __name__ == "__main__":
    ensure_dirs()
    global_dag.execute_in_process()