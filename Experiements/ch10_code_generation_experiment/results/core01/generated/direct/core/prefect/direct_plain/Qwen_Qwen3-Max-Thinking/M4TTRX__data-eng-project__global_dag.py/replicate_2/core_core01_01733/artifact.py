from prefect import flow, task
import requests
import json
import os
import subprocess
import glob
import redis
from pathlib import Path

# Constants
INGESTION_DIR = Path("dags/data/ingestion")
STAGING_DIR = Path("dags/data/staging")
SQL_TMP_DIR = Path("dags/sql/tmp")
SQL_DIR = Path("dags/sql")

# Ensure directories exist
for d in [INGESTION_DIR, STAGING_DIR, SQL_TMP_DIR]:
    d.mkdir(parents=True, exist_ok=True)

# Retry settings
RETRY_SETTINGS = {"retries": 1, "retry_delay_seconds": 10}


@task(**RETRY_SETTINGS)
def start_global():
    pass


@task(**RETRY_SETTINGS)
def end_global():
    pass


# Ingestion tasks
@task(**RETRY_SETTINGS)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    subprocess.run(["curl", "-s", url, "-o", str(output_path)], check=True)


@task(**RETRY_SETTINGS)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = INGESTION_DIR / "nuclear_plants.json"
    subprocess.run(["curl", "-s", url, "-o", str(output_path)], check=True)


@task(**RETRY_SETTINGS)
def get_nuclear_data():
    input_path = INGESTION_DIR / "nuclear_plants.json"
    output_path = INGESTION_DIR / "nuclear.csv"
    with open(input_path) as f:
        data = json.load(f)
    # Assume first resource is the CSV
    csv_url = data["resources"][0]["url"]
    subprocess.run(["curl", "-s", csv_url, "-o", str(output_path)], check=True)


@task(**RETRY_SETTINGS)
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = INGESTION_DIR / "death_resources.json"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, "w") as f:
        json.dump(response.json(), f)


@task(**RETRY_SETTINGS)
def get_death_resources(max_resource=5):
    input_path = INGESTION_DIR / "death_resources.json"
    with open(input_path) as f:
        data = json.load(f)
    resources = data["resources"][:max_resource]
    for i, resource in enumerate(resources):
        url = resource["url"]
        output_path = INGESTION_DIR / f"death_{i}.txt"
        response = requests.get(url)
        response.raise_for_status()
        with open(output_path, "w") as f:
            f.write(response.text)


@task(**RETRY_SETTINGS)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = INGESTION_DIR / "thermal_plants.json"
    subprocess.run(["curl", "-s", url, "-o", str(output_path)], check=True)


@task(**RETRY_SETTINGS)
def get_thermal_data():
    input_path = INGESTION_DIR / "thermal_plants.json"
    output_path = INGESTION_DIR / "thermal_plants_.csv"
    with open(input_path) as f:
        data = json.load(f)
    # Assume first resource is the CSV
    csv_url = data["resources"][0]["url"]
    subprocess.run(["curl", "-s", csv_url, "-o", str(output_path)], check=True)


@task(**RETRY_SETTINGS)
def import_nuclear_clean_data():
    # Placeholder: in real code, this would clean the data
    input_path = INGESTION_DIR / "nuclear.csv"
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    # Just copy for now
    with open(input_path) as src, open(output_path, "w") as dst:
        dst.write(src.read())


@task(**RETRY_SETTINGS)
def import_thermal_clean_data():
    # Placeholder: in real code, this would clean the data
    input_path = INGESTION_DIR / "thermal_plants_.csv"
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    # Just copy for now
    with open(input_path) as src, open(output_path, "w") as dst:
        dst.write(src.read())


@task(**RETRY_SETTINGS)
def create_power_plants_table():
    # Execute SQL from file
    sql_file = SQL_DIR / "create_power_plant_table.sql"
    if sql_file.exists():
        with open(sql_file) as f:
            sql = f.read()
        # In real code, execute against PostgreSQL
        # For now, just log
        print(f"Executing: {sql[:50]}...")


@task(**RETRY_SETTINGS)
def create_death_table():
    # Execute SQL from file
    sql_file = SQL_DIR / "create_death_table.sql"
    if sql_file.exists():
        with open(sql_file) as f:
            sql = f.read()
        # In real code, execute against PostgreSQL
        print(f"Executing: {sql[:50]}...")


@task(**RETRY_SETTINGS)
def load_data_from_ingestion():
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    death_files = glob.glob(str(INGESTION_DIR / "death_*.txt"))
    raw_data = []
    imported_files = []
    for f in death_files:
        with open(f) as file:
            raw_data.extend(file.readlines())
        imported_files.append(f)
    r.set("death_raw", json.dumps(raw_data))
    r.set("imported_death_files", json.dumps(imported_files))


@task(**RETRY_SETTINGS)
def cleanse_death_data():
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    raw_data = json.loads(r.get("death_raw"))
    city_geo_path = INGESTION_DIR / "city_geo_loc.csv"
    # Placeholder: real cleansing logic would go here
    sql_statements = []
    for line in raw_data:
        # Dummy insert
        sql_statements.append(f"INSERT INTO deaths VALUES ('{line.strip()}');")
    output_path = SQL_TMP_DIR / "death_insert.sql"
    with open(output_path, "w") as f:
        f.write("\n".join(sql_statements))


@task(**RETRY_SETTINGS)
def death_emptiness_check():
    sql_path = SQL_TMP_DIR / "death_insert.sql"
    if not sql_path.exists():
        return False
    return os.path.getsize(sql_path) > 0


@task(**RETRY_SETTINGS)
def store_deaths_in_postgres():
    sql_path = SQL_TMP_DIR / "death_insert.sql"
    if sql_path.exists():
        with open(sql_path) as f:
            sql = f.read()
        # In real code, execute against PostgreSQL
        print(f"Executing death inserts: {len(sql.split(';'))} statements")


@task(**RETRY_SETTINGS)
def clean_tmp_death_files():
    r = redis.Redis(host="redis", port=6379)
    r.delete("death_raw")
    r.delete("imported_death_files")
    sql_path = SQL_TMP_DIR / "death_insert.sql"
    if sql_path.exists():
        sql_path.unlink()


@task(**RETRY_SETTINGS)
def create_plant_persist_sql_query():
    nuclear_path = STAGING_DIR / "nuclear_clean_datas.csv"
    thermal_path = STAGING_DIR / "thermal_plants_clean.csv"
    sql_statements = []
    # Dummy logic: read both files and generate inserts
    for path in [nuclear_path, thermal_path]:
        if path.exists():
            with open(path) as f:
                for line in f:
                    sql_statements.append(f"INSERT INTO power_plants VALUES ('{line.strip()}');")
    output_path = SQL_TMP_DIR / "plant_insert.sql"
    with open(output_path, "w") as f:
        f.write("\n".join(sql_statements))


@task(**RETRY_SETTINGS)
def store_plants_in_postgres():
    sql_path = SQL_TMP_DIR / "plant_insert.sql"
    if sql_path.exists():
        with open(sql_path) as f:
            sql = f.read()
        # In real code, execute against PostgreSQL
        print(f"Executing plant inserts: {len(sql.split(';'))} statements")


@flow
def ingestion_pipeline():
    # Start ingestion
    start = start_global.submit()

    # Parallel ingestion tasks
    city_geo = get_city_code_geo.submit(wait_for=[start])
    nuclear_json = get_nuclear_json.submit(wait_for=[start])
    death_list = get_death_resource_list.submit(wait_for=[start])
    thermal_json = get_thermal_json.submit(wait_for=[start])

    # Dependent tasks
    nuclear_data = get_nuclear_data.submit(wait_for=[nuclear_json])
    death_resources = get_death_resources.submit(wait_for=[death_list])
    thermal_data = get_thermal_data.submit(wait_for=[thermal_json])

    # Wait for all to complete
    return [
        city_geo.result(),
        nuclear_data.result(),
        death_resources.result(),
        thermal_data.result(),
    ]


@flow
def staging_pipeline():
    # Start staging
    start = start_global.submit()

    # Initial staging tasks (with dependencies as per description)
    nuclear_clean = import_nuclear_clean_data.submit(wait_for=[start])
    thermal_clean = import_thermal_clean_data.submit(wait_for=[nuclear_clean])
    create_plants = create_power_plants_table.submit(wait_for=[thermal_clean])
    create_deaths = create_death_table.submit(wait_for=[start])

    # Death data path
    load_death = load_data_from_ingestion.submit(wait_for=[create_deaths])
    cleanse_death = cleanse_death_data.submit(wait_for=[load_death])
    death_check = death_emptiness_check.submit(wait_for=[cleanse_death])

    # Conditional branch for death persistence
    if death_check.result():
        store_deaths = store_deaths_in_postgres.submit(wait_for=[death_check])
        clean_tmp = clean_tmp_death_files.submit(wait_for=[store_deaths])
    else:
        clean_tmp = clean_tmp_death_files.submit(wait_for=[death_check])

    # Plant data path
    create_sql = create_plant_persist_sql_query.submit(wait_for=[create_plants])
    store_plants = store_plants_in_postgres.submit(wait_for=[create_sql])

    # Wait for all staging to complete
    return [clean_tmp.result(), store_plants.result()]


@flow
def global_dag():
    start_global()
    ingestion_pipeline()
    staging_pipeline()
    end_global()


if __name__ == "__main__":
    # For manual execution
    global_dag()
    # Note: For scheduled runs, deploy with:
    # prefect deployment build global_dag.py:global_dag -n global_dag_deployment
    # and set schedule via Prefect UI or CLI (schedule type is manual per description)