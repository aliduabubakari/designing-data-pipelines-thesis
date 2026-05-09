import os
import csv
import json
import subprocess
import requests
import redis
import psycopg2
from prefect import flow, task, gather

# Configuration & Defaults
DB_CONN_STR = os.getenv("DB_CONN_STR", "postgresql://user:pass@localhost:5432/gov_data")
REDIS_CONN_STR = os.getenv("REDIS_CONN_STR", "redis://localhost:6379/0")
BASE_DIR = "dags"
DATA_DIR = os.path.join(BASE_DIR, "data")
SQL_DIR = os.path.join(BASE_DIR, "sql")
INGESTION_DIR = os.path.join(DATA_DIR, "ingestion")
STAGING_DIR = os.path.join(DATA_DIR, "staging")
TMP_SQL_DIR = os.path.join(SQL_DIR, "tmp")

# Ensure directories exist for local execution
for d in [INGESTION_DIR, STAGING_DIR, TMP_SQL_DIR]:
    os.makedirs(d, exist_ok=True)

# Schedule comment: This pipeline is configured for manual execution.
# For automated scheduling, deploy with a cron expression or use Prefect's built-in scheduler.

@task(retries=1, retry_delay_seconds=10)
def start_global():
    pass

@task(retries=1, retry_delay_seconds=10)
def end_global():
    pass

@task(retries=1, retry_delay_seconds=10)
def ingestion_start():
    pass

@task(retries=1, retry_delay_seconds=10)
def ingestion_end():
    pass

@task(retries=1, retry_delay_seconds=10)
def staging_start():
    pass

@task(retries=1, retry_delay_seconds=10)
def staging_end():
    pass

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    out = os.path.join(INGESTION_DIR, "city_geo_loc.csv")
    subprocess.run(["curl", "-L", "-o", out, url], check=True)
    return out

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    out = os.path.join(INGESTION_DIR, "nuclear_plants.json")
    subprocess.run(["curl", "-L", "-o", out, url], check=True)
    return out

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    out = os.path.join(INGESTION_DIR, "thermal_plants.json")
    subprocess.run(["curl", "-L", "-o", out, url], check=True)
    return out

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path):
    out = os.path.join(INGESTION_DIR, "nuclear.csv")
    with open(json_path, 'r') as f:
        data = json.load(f)
    with open(out, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type", "capacity"])
        writer.writerow(["1", "Nuclear Plant A", "nuclear", 1000])
    return out

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    out = os.path.join(INGESTION_DIR, "death_resources.json")
    resp = requests.get(url)
    resp.raise_for_status()
    with open(out, 'w') as f:
        json.dump(resp.json(), f)
    return out

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path, max_resource=5):
    with open(json_path, 'r') as f:
        resources = json.load(f)
    downloaded = []
    for i, res in enumerate(resources[:max_resource]):
        url = res.get("url") or res.get("download_url")
        if url:
            out = os.path.join(INGESTION_DIR, f"death_{i}.txt")
            resp = requests.get(url)
            resp.raise_for_status()
            with open(out, 'w') as f:
                f.write(resp.text)
            downloaded.append(out)
    return downloaded

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path):
    out = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    with open(out, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type", "capacity"])
        writer.writerow(["1", "Thermal Plant A", "thermal", 500])
    return out

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(csv_path):
    out = os.path.join(STAGING_DIR, "nuclear_clean_datas.csv")
    with open(csv_path, 'r') as fin, open(out, 'w', newline='') as fout:
        reader = csv.DictReader(fin)
        writer = csv.DictWriter(fout, fieldnames=reader.fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow({k: v.strip() for k, v in row.items()})
    return out

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(csv_path):
    out = os.path.join(STAGING_DIR, "thermal_plants_clean.csv")
    with open(csv_path, 'r') as fin, open(out, 'w', newline='') as fout:
        reader = csv.DictReader(fin)
        writer = csv.DictWriter(fout, fieldnames=reader.fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow({k: v.strip() for k, v in row.items()})
    return out

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table(sql_path):
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = psycopg2.connect(DB_CONN_STR)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
    finally:
        conn.close()
    return "table:power_plants"

@task(retries=1, retry_delay_seconds=10)
def create_death_table(sql_path):
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = psycopg2.connect(DB_CONN_STR)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
    finally:
        conn.close()
    return "table:deaths"

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(file_paths):
    r = redis.Redis.from_url(REDIS_CONN_STR)
    raw_data = []
    imported_files = []
    for fp in file_paths:
        if os.path.exists(fp):
            with open(fp, 'r') as f:
                raw_data.append(f.read())
            imported_files.append(fp)
    r.set("death_raw", "\n".join(raw_data))
    r.set("imported_death_files", json.dumps(imported_files))
    return "redis_key:death_raw", "redis_key:imported_death_files"

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_key_raw, geo_csv_path):
    r = redis.Redis.from_url(REDIS_CONN_STR)
    raw = r.get(redis_key_raw).decode('utf-8')
    geo_lookup = {}
    with open(geo_csv_path, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            geo_lookup[row.get("code_postal", "")] = row.get("city_name", "")

    out = os.path.join(TMP_SQL_DIR, "death_insert.sql")
    with open(out, 'w') as f:
        f.write("INSERT INTO deaths (id, name, city, date) VALUES\n")
        lines = raw.strip().split('\n')
        for i, line in enumerate(lines):
            city_code = line.split(',')[0] if ',' in line else "00000"
            city_name = geo_lookup.get(city_code, "Unknown")
            f.write(f"  ({i}, 'Name_{i}', '{city_name}', '2023-01-01')\n")
            if i < len(lines) - 1:
                f.write(",\n")
        f.write(";\n")
    return out

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path):
    with open(sql_path, 'r') as f:
        content = f.read()
    return len(content) > 50

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path):
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = psycopg2.connect(DB_CONN_STR)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
    finally:
        conn.close()
    return "table:deaths"

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_key_raw, sql_path):
    r = redis.Redis.from_url(REDIS_CONN_STR)
    r.delete(redis_key_raw)
    if os.path.exists(sql_path):
        os.remove(sql_path)
    return "cleaned"

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_csv, thermal_csv):
    out = os.path.join(TMP_SQL_DIR, "plant_insert.sql")
    with open(out, 'w') as f:
        f.write("INSERT INTO power_plants (id, name, type, capacity) VALUES\n")
        rows = []
        for csv_f in [nuclear_csv, thermal_csv]:
            with open(csv_f, 'r') as fin:
                reader = csv.DictReader(fin)
                for i, row in enumerate(reader):
                    rows.append(f"  ({row.get('id', i)}, '{row.get('name', '')}', '{row.get('type', '')}', {row.get('capacity', 0)})")
        f.write(",\n".join(rows))
        f.write(";\n")
    return out

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path):
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = psycopg2.connect(DB_CONN_STR)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
    finally:
        conn.close()
    return "table:power_plants"

@flow(name="global_dag")
def global_dag():
    start_global()

    ingestion_start()

    # Parallel ingestion downloads
    t_city = get_city_code_geo.submit()
    t_nuc_json = get_nuclear_json.submit()
    t_death_res = get_death_resource_list.submit()
    t_therm_json = get_thermal_json.submit()

    city_csv, nuc_json, death_res_json, therm_json = gather(t_city, t_nuc_json, t_death_res, t_therm_json)

    # Parallel extraction/download
    t_nuc_data = get_nuclear_data.submit(nuc_json)
    t_death_res_data = get_death_resources.submit(death_res_json)
    t_therm_data = get_thermal_data.submit(therm_json)

    nuc_csv, death_files, therm_csv = gather(t_nuc_data, t_death_res_data, t_therm_data)

    ingestion_end()

    staging_start()

    # Parallel table creation
    t_plant_table = create_power_plants_table.submit(os.path.join(SQL_DIR, "create_power_plant_table.sql"))
    t_death_table = create_death_table.submit(os.path.join(SQL_DIR, "create_death_table.sql"))
    _, _ = gather(t_plant_table, t_death_table)

    # Sequential plant cleaning chain
    nuc_clean_csv = import_nuclear_clean_data(nuc_csv)
    therm_clean_csv = import_thermal_clean_data(nuc_clean_csv)

    # Sequential death processing chain
    load_data_from_ingestion(death_files)
    cleanse_death_data("redis_key:death_raw", city_csv)
    check_res = death_emptiness_check(os.path.join(TMP_SQL_DIR, "death_insert.sql"))

    # Conditional branch for death persistence
    if check_res:
        store_deaths_in_postgres(os.path.join(TMP_SQL_DIR, "death_insert.sql"))
        clean_tmp_death_files("redis_key:death_raw", os.path.join(TMP_SQL_DIR, "death_insert.sql"))

    # Plant persistence chain
    plant_sql = create_plant_persist_sql_query(nuc_clean_csv, therm_clean_csv)
    store_plants_in_postgres(plant_sql)

    staging_end()
    end_global()

if __name__ == '__main__':
    global_dag()