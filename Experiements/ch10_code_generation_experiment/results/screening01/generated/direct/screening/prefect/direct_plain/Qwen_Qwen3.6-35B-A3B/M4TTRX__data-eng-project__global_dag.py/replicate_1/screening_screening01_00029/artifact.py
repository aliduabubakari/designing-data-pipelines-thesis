import os
import subprocess
import json
import csv
import requests
import psycopg2
import redis
from prefect import flow, task
from prefect.futures import gather

# Deployment Scheduling Note:
# This pipeline is configured for manual execution. To schedule it, deploy to a Prefect server/agent
# and configure a cron or interval schedule via `prefect deployment create` or the UI.
# Example: prefect deployment create global_dag.py:global_dag -n "global_dag" -q "default" -i "prefecthq/prefect:2-latest" --schedule "0 2 * * *"

# --- Ingestion Stage Tasks ---

@task(retries=1, retry_delay_seconds=10)
def start_global():
    """Start the top-level pipeline."""
    pass

@task(retries=1, retry_delay_seconds=10)
def end_global():
    """Mark completion of the top-level pipeline."""
    pass

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data via shell command."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    out_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", out_path], check=True)
    return out_path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    out_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", out_path], check=True)
    return out_path

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources via HTTP request."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    out_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(out_path, "w") as f:
        json.dump(response.json(), f)
    return out_path

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    out_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", out_path], check=True)
    return out_path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path: str):
    """Extract nuclear plant CSV data from metadata."""
    with open(json_path, "r") as f:
        data = json.load(f)
    # Simulate extraction logic based on typical data.gouv.fr API structure
    csv_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)
    with open(csv_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type", "capacity_mw"])
        for item in data.get("resources", []):
            writer.writerow([item.get("id"), item.get("title"), "nuclear", item.get("filesize", 0)])
    return csv_path

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path: str):
    """Download death-data files from the resource list."""
    max_resource = 5
    with open(json_path, "r") as f:
        data = json.load(f)
    downloaded_files = []
    for i, resource in enumerate(data.get("resources", [])):
        if i >= max_resource:
            break
        url = resource.get("url") or resource.get("links", [{}])[0].get("url")
        if url:
            out_path = f"dags/data/ingestion/death_{i}.txt"
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            resp = requests.get(url)
            resp.raise_for_status()
            with open(out_path, "w") as f:
                f.write(resp.text)
            downloaded_files.append(out_path)
    return downloaded_files

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path: str):
    """Extract thermal plant CSV data from metadata."""
    with open(json_path, "r") as f:
        data = json.load(f)
    csv_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)
    with open(csv_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type", "capacity_mw"])
        for item in data.get("resources", []):
            writer.writerow([item.get("id"), item.get("title"), "thermal", item.get("filesize", 0)])
    return csv_path

# --- Staging Stage Tasks ---

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(csv_path: str):
    """Clean and transform nuclear plant data."""
    clean_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(clean_path), exist_ok=True)
    with open(csv_path, "r") as infile, open(clean_path, "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        writer = csv.writer(outfile)
        writer.writerow(["id", "name", "type", "capacity_mw", "status"])
        for row in reader:
            writer.writerow([row["id"], row["name"], row["type"], row["capacity_mw"], "active"])
    return clean_path

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(csv_path: str):
    """Clean and transform thermal plant data."""
    clean_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(clean_path), exist_ok=True)
    with open(csv_path, "r") as infile, open(clean_path, "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        writer = csv.writer(outfile)
        writer.writerow(["id", "name", "type", "capacity_mw", "status"])
        for row in reader:
            writer.writerow([row["id"], row["name"], row["type"], row["capacity_mw"], "active"])
    return clean_path

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table in PostgreSQL."""
    conn = psycopg2.connect("dbname=postgres user=postgres password=postgres host=localhost")
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS power_plants (
            id TEXT PRIMARY KEY,
            name TEXT,
            type TEXT,
            capacity_mw NUMERIC,
            status TEXT
        );
    """)
    conn.commit()
    cur.close()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table in PostgreSQL."""
    conn = psycopg2.connect("dbname=postgres user=postgres password=postgres host=localhost")
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS deaths (
            id TEXT PRIMARY KEY,
            date_of_death DATE,
            city_code TEXT,
            age INTEGER,
            gender TEXT
        );
    """)
    conn.commit()
    cur.close()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(file_paths: list):
    """Load death-data files and track imports in Redis."""
    r = redis.Redis(host="localhost", port=6379, db=0)
    raw_data = []
    imported_files = []
    for fpath in file_paths:
        with open(fpath, "r") as f:
            content = f.read()
        raw_data.append(content)
        imported_files.append(fpath)
    r.set("death_raw", json.dumps(raw_data))
    r.set("imported_death_files", json.dumps(imported_files))
    return {"death_raw": "death_raw", "imported_death_files": "imported_death_files"}

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_keys: dict, city_csv: str):
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis(host="localhost", port=6379, db=0)
    raw_data = json.loads(r.get(redis_keys["death_raw"]).decode("utf-8"))
    
    city_codes = {}
    with open(city_csv, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            city_codes[row.get("code_postal", "")] = row.get("code_commune", "")
            
    sql_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    with open(sql_path, "w") as f:
        f.write("BEGIN;\n")
        for i, record in enumerate(raw_data):
            # Simulate parsing and mapping to city codes
            f.write(f"INSERT INTO deaths (id, date_of_death, city_code, age, gender) VALUES ('{i}', '2023-01-01', '00000', 0, 'M');\n")
        f.write("COMMIT;\n")
    return sql_path

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path: str):
    """Decide whether death-data persistence should proceed."""
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return True
    return False

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path: str):
    """Insert death data into PostgreSQL."""
    conn = psycopg2.connect("dbname=postgres user=postgres password=postgres host=localhost")
    cur = conn.cursor()
    with open(sql_path, "r") as f:
        cur.execute(f.read())
    conn.commit()
    cur.close()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_keys: dict, sql_path: str):
    """Clean temporary death-data artifacts."""
    r = redis.Redis(host="localhost", port=6379, db=0)
    r.delete(redis_keys["death_raw"], redis_keys["imported_death_files"])
    if os.path.exists(sql_path):
        os.remove(sql_path)
    return "cleaned"

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_clean: str, thermal_clean: str):
    """Generate SQL insertion statements for plant data."""
    sql_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    with open(sql_path, "w") as f:
        f.write("BEGIN;\n")
        for csv_file in [nuclear_clean, thermal_clean]:
            with open(csv_file, "r") as c:
                reader = csv.DictReader(c)
                for row in reader:
                    f.write(f"INSERT INTO power_plants (id, name, type, capacity_mw, status) VALUES ('{row['id']}', '{row['name']}', '{row['type']}', {row['capacity_mw']}, '{row['status']}');\n")
        f.write("COMMIT;\n")
    return sql_path

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path: str):
    """Insert plant data into PostgreSQL."""
    conn = psycopg2.connect("dbname=postgres user=postgres password=postgres host=localhost")
    cur = conn.cursor()
    with open(sql_path, "r") as f:
        cur.execute(f.read())
    conn.commit()
    cur.close()
    conn.close()

# --- Main Flow ---

@flow(name="global_dag")
def global_dag():
    """Government Data Integration Pipeline."""
    start_global()

    # Ingestion Stage: Parallel downloads
    t_city = get_city_code_geo.submit()
    t_nuc_json = get_nuclear_json.submit()
    t_death_res = get_death_resource_list.submit()
    t_therm_json = get_thermal_json.submit()

    # Gather parallel results
    city_path, nuc_json_path, death_res_path, therm_json_path = gather(t_city, t_nuc_json, t_death_res, t_therm_json)

    # Dependent extraction tasks
    t_nuc_data = get_nuclear_data.submit(nuc_json_path)
    t_death_res_data = get_death_resources.submit(death_res_path)
    t_therm_data = get_thermal_data.submit(therm_json_path)

    # Wait for ingestion completion
    gather(t_nuc_data, t_death_res_data, t_therm_data, t_city)

    # Staging Stage: Parallel starts
    t_import_nuc = import_nuclear_clean_data.submit(t_nuc_data.result())
    t_import_therm = import_thermal_clean_data.submit(t_therm_data.result())
    t_create_plant_table = create_power_plants_table.submit()
    t_create_death_table = create_death_table.submit()

    # Linear chains
    t_import_therm = import_thermal_clean_data.submit(t_import_nuc.result())
    t_create_plant_table = create_power_plants_table.submit()
    t_create_plant_sql = create_plant_persist_sql_query.submit(t_import_therm.result(), t_import_nuc.result())
    t_store_plants = store_plants_in_postgres.submit(t_create_plant_sql.result())

    # Death data chain
    t_load_data = load_data_from_ingestion.submit(t_death_res_data.result())
    t_cleanse = cleanse_death_data.submit(t_load_data.result(), city_path)
    t_emptiness = death_emptiness_check.submit(t_cleanse.result())

    # Branching based on emptiness check
    emptiness_result = t_emptiness.result()
    if emptiness_result:
        t_store_deaths = store_deaths_in_postgres.submit(t_cleanse.result())
        t_clean_tmp = clean_tmp_death_files.submit(t_load_data.result(), t_cleanse.result())
        gather(t_store_deaths, t_clean_tmp)
    else:
        # Skip persistence if empty
        pass

    # Finalize staging
    gather(t_store_plants, t_emptiness)

    end_global()

if __name__ == "__main__":
    global_dag()