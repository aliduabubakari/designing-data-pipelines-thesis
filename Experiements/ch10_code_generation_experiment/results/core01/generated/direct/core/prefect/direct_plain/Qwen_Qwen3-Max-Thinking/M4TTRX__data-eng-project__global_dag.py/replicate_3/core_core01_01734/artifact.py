import os
import json
import requests
import subprocess
from pathlib import Path
from typing import List, Dict, Any, Optional

from prefect import flow, task
from prefect.tasks import task_input_hash
from prefect.blocks.system import Secret
from prefect_sqlalchemy import SqlAlchemyConnector
import redis


# Constants
DATA_DIR = Path("dags/data")
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
SQL_DIR = Path("dags/sql")
TMP_SQL_DIR = SQL_DIR / "tmp"

# Ensure directories exist
for d in [INGESTION_DIR, STAGING_DIR, TMP_SQL_DIR]:
    d.mkdir(parents=True, exist_ok=True)


@task(retries=1, retry_delay_seconds=10)
def start_global():
    """Start the top-level pipeline."""
    pass


@task(retries=1, retry_delay_seconds=10)
def end_global():
    """Mark completion of the top-level pipeline."""
    pass


# Ingestion Pipeline Tasks
@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    subprocess.run(["curl", "-s", "-L", url, "-o", str(output_path)], check=True)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = INGESTION_DIR / "nuclear_plants.json"
    subprocess.run(["curl", "-s", "-L", url, "-o", str(output_path)], check=True)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data():
    """Extract nuclear plant CSV data from metadata."""
    json_path = INGESTION_DIR / "nuclear_plants.json"
    csv_path = INGESTION_DIR / "nuclear.csv"
    
    with open(json_path, "r") as f:
        data = json.load(f)
    
    # Find CSV resource
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format") == "csv":
            csv_url = resource.get("url")
            break
    
    if csv_url:
        response = requests.get(csv_url)
        response.raise_for_status()
        with open(csv_path, "wb") as f:
            f.write(response.content)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = INGESTION_DIR / "death_resources.json"
    
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, "w") as f:
        json.dump(response.json(), f)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(max_resource: int = 5):
    """Download death-data files from the resource list."""
    json_path = INGESTION_DIR / "death_resources.json"
    
    with open(json_path, "r") as f:
        data = json.load(f)
    
    resources = data.get("resources", [])[:max_resource]
    for i, resource in enumerate(resources):
        if resource.get("format") == "txt":
            url = resource.get("url")
            if url:
                filename = f"death_{i}.txt"
                output_path = INGESTION_DIR / filename
                response = requests.get(url)
                response.raise_for_status()
                with open(output_path, "wb") as f:
                    f.write(response.content)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = INGESTION_DIR / "thermal_plants.json"
    subprocess.run(["curl", "-s", "-L", url, "-o", str(output_path)], check=True)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data():
    """Extract thermal plant CSV data from metadata."""
    json_path = INGESTION_DIR / "thermal_plants.json"
    csv_path = INGESTION_DIR / "thermal_plants_.csv"
    
    with open(json_path, "r") as f:
        data = json.load(f)
    
    # Find CSV resource
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format") == "csv":
            csv_url = resource.get("url")
            break
    
    if csv_url:
        response = requests.get(csv_url)
        response.raise_for_status()
        with open(csv_path, "wb") as f:
            f.write(response.content)


# Staging Pipeline Tasks
@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data():
    """Clean and transform nuclear plant data."""
    input_path = INGESTION_DIR / "nuclear.csv"
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    
    # Placeholder for actual cleaning logic
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        outfile.write(infile.read())


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data():
    """Clean and transform thermal plant data."""
    input_path = INGESTION_DIR / "thermal_plants_.csv"
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    
    # Placeholder for actual cleaning logic
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        outfile.write(infile.read())


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table."""
    sql_file = SQL_DIR / "create_power_plant_table.sql"
    with open(sql_file, "r") as f:
        sql = f.read()
    
    # Execute SQL
    db_block = SqlAlchemyConnector.load("postgres-default")
    with db_block.get_connection() as conn:
        conn.execute(sql)


@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    sql_file = SQL_DIR / "create_death_table.sql"
    with open(sql_file, "r") as f:
        sql = f.read()
    
    # Execute SQL
    db_block = SqlAlchemyConnector.load("postgres-default")
    with db_block.get_connection() as conn:
        conn.execute(sql)


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion():
    """Load death-data files and track imports in Redis."""
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    
    death_files = list(INGESTION_DIR.glob("death_*.txt"))
    imported_files = []
    
    for file_path in death_files:
        with open(file_path, "r") as f:
            content = f.read()
        r.set(f"death_raw:{file_path.name}", content)
        imported_files.append(file_path.name)
    
    r.set("imported_death_files", json.dumps(imported_files))


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data():
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    city_geo_path = INGESTION_DIR / "city_geo_loc.csv"
    
    # Load city geo data
    with open(city_geo_path, "r") as f:
        city_geo = f.read()
    
    # Get all death raw keys
    death_keys = r.keys("death_raw:*")
    all_deaths = []
    for key in death_keys:
        all_deaths.append(r.get(key))
    
    # Placeholder for actual cleansing logic
    sql_statements = "INSERT INTO deaths VALUES (...); -- placeholder\n" * len(all_deaths)
    
    output_path = TMP_SQL_DIR / "death_insert.sql"
    with open(output_path, "w") as f:
        f.write(sql_statements)


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check() -> bool:
    """Decide whether death-data persistence should proceed."""
    sql_path = TMP_SQL_DIR / "death_insert.sql"
    if not sql_path.exists():
        return False
    return os.path.getsize(sql_path) > 0


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres():
    """Insert death data into PostgreSQL."""
    sql_path = TMP_SQL_DIR / "death_insert.sql"
    with open(sql_path, "r") as f:
        sql = f.read()
    
    db_block = SqlAlchemyConnector.load("postgres-default")
    with db_block.get_connection() as conn:
        conn.execute(sql)


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    r = redis.Redis(host="redis", port=6379)
    
    # Delete Redis keys
    death_keys = r.keys("death_raw:*")
    for key in death_keys:
        r.delete(key)
    r.delete("imported_death_files")
    
    # Delete SQL file
    sql_path = TMP_SQL_DIR / "death_insert.sql"
    if sql_path.exists():
        sql_path.unlink()


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query():
    """Generate SQL insertion statements for plant data."""
    nuclear_path = STAGING_DIR / "nuclear_clean_datas.csv"
    thermal_path = STAGING_DIR / "thermal_plants_clean.csv"
    
    # Placeholder for actual SQL generation
    sql_statements = "INSERT INTO power_plants VALUES (...); -- placeholder\n"
    
    output_path = TMP_SQL_DIR / "plant_insert.sql"
    with open(output_path, "w") as f:
        f.write(sql_statements)


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres():
    """Insert plant data into PostgreSQL."""
    sql_path = TMP_SQL_DIR / "plant_insert.sql"
    with open(sql_path, "r") as f:
        sql = f.read()
    
    db_block = SqlAlchemyConnector.load("postgres-default")
    with db_block.get_connection() as conn:
        conn.execute(sql)


@task(retries=1, retry_delay_seconds=10)
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    # Start ingestion
    get_city_code_geo.submit()
    get_nuclear_json.submit()
    get_death_resource_list.submit()
    get_thermal_json.submit()
    
    # Wait for initial downloads
    get_nuclear_json_result = get_nuclear_json.submit()
    get_nuclear_json_result.result()
    get_nuclear_data.submit()
    
    get_death_resource_list_result = get_death_resource_list.submit()
    get_death_resource_list_result.result()
    get_death_resources.submit()
    
    get_thermal_json_result = get_thermal_json.submit()
    get_thermal_json_result.result()
    get_thermal_data.submit()
    
    # Wait for all to complete
    get_city_code_geo.submit().result()
    get_nuclear_data.submit().result()
    get_death_resources.submit().result()
    get_thermal_data.submit().result()


@task(retries=1, retry_delay_seconds=10)
def staging_pipeline():
    """Execute the staging-stage subgraph for transformation and persistence."""
    # Start staging
    import_nuclear_clean_data.submit()
    import_thermal_clean_data.submit()
    create_power_plants_table.submit()
    create_death_table.submit()
    
    # Wait for initial staging tasks
    import_nuclear_clean_data_result = import_nuclear_clean_data.submit()
    import_nuclear_clean_data_result.result()
    import_thermal_clean_data_result = import_thermal_clean_data.submit()
    import_thermal_clean_data_result.result()
    create_power_plants_table_result = create_power_plants_table.submit()
    create_power_plants_table_result.result()
    create_death_table_result = create_death_table.submit()
    create_death_table_result.result()
    
    # Death data flow
    load_data_from_ingestion.submit()
    load_data_from_ingestion_result = load_data_from_ingestion.submit()
    load_data_from_ingestion_result.result()
    cleanse_death_data.submit()
    cleanse_death_data_result = cleanse_death_data.submit()
    cleanse_death_data_result.result()
    should_persist = death_emptiness_check.submit()
    
    # Conditional death persistence
    if should_persist.result():
        store_deaths_in_postgres.submit()
        store_deaths_in_postgres_result = store_deaths_in_postgres.submit()
        store_deaths_in_postgres_result.result()
        clean_tmp_death_files.submit()
        clean_tmp_death_files_result = clean_tmp_death_files.submit()
        clean_tmp_death_files_result.result()
    
    # Plant data flow
    create_plant_persist_sql_query.submit()
    create_plant_persist_sql_query_result = create_plant_persist_sql_query.submit()
    create_plant_persist_sql_query_result.result()
    store_plants_in_postgres.submit()
    store_plants_in_postgres_result = store_plants_in_postgres.submit()
    store_plants_in_postgres_result.result()


@flow
def global_dag():
    """Government Data Integration Pipeline."""
    start_global()
    ingestion_pipeline()
    staging_pipeline()
    end_global()


# Note: For scheduling, deploy with:
# prefect deployment build global_dag.py:global_dag -n global_dag_deployment --cron "0 0 * * *"  # example daily schedule
if __name__ == "__main__":
    global_dag()