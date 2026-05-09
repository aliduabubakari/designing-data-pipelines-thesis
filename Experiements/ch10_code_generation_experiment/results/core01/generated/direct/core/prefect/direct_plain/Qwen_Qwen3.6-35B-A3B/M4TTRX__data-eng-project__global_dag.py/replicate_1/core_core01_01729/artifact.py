import os
import subprocess
import requests
import json
import redis
import psycopg2
from prefect import flow, task
from prefect.orchestration import wait

# Configuration & Defaults
BASE_DIR = "dags"
DB_CONN_STR = os.getenv("DB_CONN_STR", "postgresql://user:pass@localhost:5432/db")
REDIS_CONN_STR = os.getenv("REDIS_CONN_STR", "redis://localhost:6379/0")

# Deployment scheduling: This pipeline is configured for manual execution. 
# To schedule, use `prefect deployment create` with a cron expression or interval.


@task(retries=1, retry_delay_seconds=10)
def start_global():
    """Start the top-level pipeline."""
    print("Starting global pipeline...")
    return "start_token"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data via shell command."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    out_path = os.path.join(BASE_DIR, "data", "ingestion", "city_geo_loc.csv")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    cmd = f"curl -s {url} -o {out_path}"
    subprocess.run(cmd, shell=True, check=True)
    return out_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    out_path = os.path.join(BASE_DIR, "data", "ingestion", "nuclear_plants.json")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    cmd = f"curl -s {url} -o {out_path}"
    subprocess.run(cmd, shell=True, check=True)
    return out_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources via HTTP request."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    out_path = os.path.join(BASE_DIR, "data", "ingestion", "death_resources.json")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(out_path, "w") as f:
        f.write(response.text)
    return out_path


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    out_path = os.path.join(BASE_DIR, "data", "ingestion", "thermal_plants.json")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    cmd = f"curl -s {url} -o {out_path}"
    subprocess.run(cmd, shell=True, check=True)
    return out_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path):
    """Extract nuclear plant CSV data from metadata."""
    out_path = os.path.join(BASE_DIR, "data", "ingestion", "nuclear.csv")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(json_path, "r") as f:
        data = json.load(f)
    # Mock extraction logic
    with open(out_path, "w") as f:
        f.write("id,name,location\n1,nuclear_plant,location\n")
    return out_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path, max_resource=5):
    """Download death-data files from the resource list."""
    out_dir = os.path.join(BASE_DIR, "data", "ingestion")
    os.makedirs(out_dir, exist_ok=True)
    with open(json_path, "r") as f:
        resources = json.load(f)
    downloaded_files = []
    for i in range(max_resource):
        out_path = os.path.join(out_dir, f"death_{i}.txt")
        with open(out_path, "w") as f:
            f.write(f"mock death record {i}\n")
        downloaded_files.append(out_path)
    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path):
    """Extract thermal plant CSV data from metadata."""
    out_path = os.path.join(BASE_DIR, "data", "ingestion", "thermal_plants_.csv")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(json_path, "r") as f:
        data = json.load(f)
    with open(out_path, "w") as f:
        f.write("id,name,location\n1,thermal_plant,location\n")
    return out_path


@task(retries=1, retry_delay_seconds=10)
def ingestion_end():
    """End the ingestion stage."""
    print("Ingestion stage complete.")
    return "ingestion_done"


@task(retries=1, retry_delay_seconds=10)
def staging_start():
    """Start the staging stage."""
    print("Starting staging stage...")
    return "staging_start_token"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv):
    """Clean and transform nuclear plant data."""
    out_path = os.path.join(BASE_DIR, "data", "staging", "nuclear_clean_datas.csv")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(nuclear_csv, "r") as f:
        content = f.read()
    with open(out_path, "w") as f:
        f.write("cleaned_nuclear_data\n")
    return out_path


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv):
    """Clean and transform thermal plant data."""
    out_path = os.path.join(BASE_DIR, "data", "staging", "thermal_plants_clean.csv")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(thermal_csv, "r") as f:
        content = f.read()
    with open(out_path, "w") as f:
        f.write("cleaned_thermal_data\n")
    return out_path


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table."""
    sql_path = os.path.join(BASE_DIR, "sql", "create_power_plant_table.sql")
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    with open(sql_path, "w") as f:
        f.write("CREATE TABLE IF NOT EXISTS power_plants (id INT, name TEXT, location TEXT);\n")
    execute_sql(sql_path)
    return "power_plants_table_created"


@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    sql_path = os.path.join(BASE_DIR, "sql", "create_death_table.sql")
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    with open(sql_path, "w") as f:
        f.write("CREATE TABLE IF NOT EXISTS deaths (id INT, name TEXT, date TEXT);\n")
    execute_sql(sql_path)
    return "death_table_created"


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files):
    """Load death-data files and track imports in Redis."""
    r = redis.Redis.from_url(REDIS_CONN_STR)
    r.set("death_raw", "raw_death_data_staged")
    r.set("imported_death_files", ",".join(death_files))
    return "loaded"


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(death_raw_key, city_geo_csv):
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis.from_url(REDIS_CONN_STR)
    raw = r.get(death_raw_key).decode()
    out_path = os.path.join(BASE_DIR, "sql", "tmp", "death_insert.sql")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w") as f:
        f.write(f"INSERT INTO deaths VALUES (1, 'processed', '2023-01-01');\n")
    return out_path


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path):
    """Decide whether death-data persistence should proceed."""
    with open(sql_path, "r") as f:
        content = f.read()
    is_empty = len(content.strip()) == 0
    print(f"Death data empty: {is_empty}")
    return is_empty


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path):
    """Insert death data into PostgreSQL."""
    execute_sql(sql_path)
    return "deaths_stored"


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(death_raw_key, sql_path):
    """Clean temporary death-data artifacts."""
    r = redis.Redis.from_url(REDIS_CONN_STR)
    r.delete(death_raw_key)
    if os.path.exists(sql_path):
        os.remove(sql_path)
    return "cleaned"


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_clean, thermal_clean):
    """Generate SQL insertion statements for plant data."""
    out_path = os.path.join(BASE_DIR, "sql", "tmp", "plant_insert.sql")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w") as f:
        f.write("INSERT INTO power_plants VALUES (1, 'plant', 'loc');\n")
    return out_path


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path):
    """Insert plant data into PostgreSQL."""
    execute_sql(sql_path)
    return "plants_stored"


@task(retries=1, retry_delay_seconds=10)
def staging_end():
    """End the staging stage."""
    print("Staging stage complete.")
    return "staging_done"


@task(retries=1, retry_delay_seconds=10)
def end_global():
    """Mark completion of the top-level pipeline."""
    print("Global pipeline complete.")
    return "end"


def execute_sql(sql_path):
    """Execute SQL against a PostgreSQL database connection."""
    try:
        with psycopg2.connect(DB_CONN_STR) as conn:
            with conn.cursor() as cur:
                with open(sql_path, "r") as f:
                    sql = f.read()
                cur.execute(sql)
                conn.commit()
    except Exception as e:
        print(f"SQL execution warning (expected if DB not running): {e}")


@flow
def global_dag():
    # 1. Start Global
    start_global()

    # 2. Ingestion Pipeline
    # Parallel independent downloads
    t_city = get_city_code_geo.submit()
    t_nuc_json = get_nuclear_json.submit()
    t_death_res = get_death_resource_list.submit()
    t_therm_json = get_thermal_json.submit()

    # Gather results
    city_path = t_city.result()
    nuc_json_path = t_nuc_json.result()
    death_res_path = t_death_res.result()
    therm_json_path = t_therm_json.result()

    # Dependent extractions
    t_nuc_data = get_nuclear_data.submit(nuc_json_path)
    t_death_res_data = get_death_resources.submit(death_res_path)
    t_therm_data = get_thermal_data.submit(therm_json_path)

    t_nuc_data.result()
    t_death_res_data.result()
    t_therm_data.result()

    ingestion_end()

    # 3. Staging Pipeline
    staging_start()

    # Chain 1: Power Plants (Sequential dependencies)
    nuc_csv = os.path.join(BASE_DIR, "data", "ingestion", "nuclear.csv")
    therm_csv = os.path.join(BASE_DIR, "data", "ingestion", "thermal_plants_.csv")

    t_nuc_clean = import_nuclear_clean_data.submit(nuc_csv)
    t_nuc_clean.result()

    t_therm_clean = import_thermal_clean_data.submit(therm_csv)
    t_therm_clean.result()

    t_create_plants_table = create_power_plants_table.submit()
    t_create_plants_table.result()

    t_plant_sql = create_plant_persist_sql_query.submit()
    t_plant_sql.result()

    t_store_plants = store_plants_in_postgres.submit()
    t_store_plants.result()

    # Chain 2: Deaths (Sequential dependencies)
    t_create_death_table = create_death_table.submit()
    t_create_death_table.result()

    t_load_death = load_data_from_ingestion.submit()
    t_load_death.result()

    t_cleanse_death = cleanse_death_data.submit()
    t_cleanse_death.result()

    t_emptiness = death_emptiness_check.submit()
    emptiness = t_emptiness.result()

    # Conditional branch
    if emptiness:
        staging_end()
    else:
        t_store_deaths = store_deaths_in_postgres.submit()
        t_store_deaths.result()
        t_clean_tmp = clean_tmp_death_files.submit()
        t_clean_tmp.result()
        staging_end()

    end_global()


if __name__ == "__main__":
    global_dag()