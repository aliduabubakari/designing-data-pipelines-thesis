from prefect import flow, task
from prefect.tasks import task_input_hash
import requests
import json
import csv
import os
import subprocess
import redis
from pathlib import Path
from typing import List, Dict, Any, Optional
import time

# Constants
INGESTION_DIR = Path("dags/data/ingestion")
STAGING_DIR = Path("dags/data/staging")
SQL_TMP_DIR = Path("dags/sql/tmp")
SQL_DIR = Path("dags/sql")

# Ensure directories exist
for d in [INGESTION_DIR, STAGING_DIR, SQL_TMP_DIR, SQL_DIR]:
    d.mkdir(parents=True, exist_ok=True)

# Redis client (assumed to be available at redis:6379)
REDIS_CLIENT = redis.Redis(host='redis', port=6379, decode_responses=True)

# PostgreSQL connection assumed via environment or defaults
POSTGRES_DB = "postgres_default"


@task(retries=1, retry_delay_seconds=10)
def start_global():
    """Start the top-level pipeline."""
    pass


@task(retries=1, retry_delay_seconds=10)
def end_global():
    """Mark completion of the top-level pipeline."""
    pass


# === Ingestion Pipeline Tasks ===

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    subprocess.run(["curl", "-s", url, "-o", str(output_path)], check=True)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = INGESTION_DIR / "nuclear_plants.json"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data():
    """Extract nuclear plant CSV data from metadata."""
    json_path = INGESTION_DIR / "nuclear_plants.json"
    csv_path = INGESTION_DIR / "nuclear.csv"
    with open(json_path, 'r') as f:
        data = json.load(f)
    # Assume first resource is the CSV
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource['url']
            break
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear dataset")
    response = requests.get(csv_url)
    response.raise_for_status()
    with open(csv_path, 'w') as f:
        f.write(response.text)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = INGESTION_DIR / "death_resources.json"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(max_resource: int = 5):
    """Download death-data files from the resource list."""
    json_path = INGESTION_DIR / "death_resources.json"
    with open(json_path, 'r') as f:
        data = json.load(f)
    resources = [r for r in data.get('resources', []) if r.get('format', '').lower() == 'txt']
    for i, resource in enumerate(resources[:max_resource]):
        url = resource['url']
        filename = f"death_{i}.txt"
        output_path = INGESTION_DIR / filename
        response = requests.get(url)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            f.write(response.text)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = INGESTION_DIR / "thermal_plants.json"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data():
    """Extract thermal plant CSV data from metadata."""
    json_path = INGESTION_DIR / "thermal_plants.json"
    csv_path = INGESTION_DIR / "thermal_plants_.csv"
    with open(json_path, 'r') as f:
        data = json.load(f)
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource['url']
            break
    if not csv_url:
        raise ValueError("No CSV resource found in thermal dataset")
    response = requests.get(csv_url)
    response.raise_for_status()
    with open(csv_path, 'w') as f:
        f.write(response.text)


# === Staging Pipeline Tasks ===

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data():
    """Clean and transform nuclear plant data."""
    input_path = INGESTION_DIR / "nuclear.csv"
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    with open(input_path, 'r') as infile, open(output_path, 'w') as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        headers = next(reader)
        writer.writerow(headers)
        for row in reader:
            # Simple cleaning: remove empty rows
            if any(cell.strip() for cell in row):
                writer.writerow(row)


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data():
    """Clean and transform thermal plant data."""
    input_path = INGESTION_DIR / "thermal_plants_.csv"
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    with open(input_path, 'r') as infile, open(output_path, 'w') as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        headers = next(reader)
        writer.writerow(headers)
        for row in reader:
            if any(cell.strip() for cell in row):
                writer.writerow(row)


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table."""
    sql_file = SQL_DIR / "create_power_plant_table.sql"
    # In real use, this would connect to PostgreSQL and execute the SQL
    # For this example, we assume the SQL file exists and is valid
    if not sql_file.exists():
        # Create a minimal table definition if not present
        with open(sql_file, 'w') as f:
            f.write("""
            CREATE TABLE IF NOT EXISTS power_plants (
                id SERIAL PRIMARY KEY,
                name TEXT,
                type TEXT,
                capacity REAL
            );
            """)
    # Execute SQL (mocked here)
    with open(sql_file, 'r') as f:
        sql = f.read()
    # In practice: execute sql against POSTGRES_DB


@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    sql_file = SQL_DIR / "create_death_table.sql"
    if not sql_file.exists():
        with open(sql_file, 'w') as f:
            f.write("""
            CREATE TABLE IF NOT EXISTS deaths (
                id SERIAL PRIMARY KEY,
                name TEXT,
                date DATE,
                city TEXT
            );
            """)
    # Execute SQL (mocked here)
    with open(sql_file, 'r') as f:
        sql = f.read()


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion():
    """Load death-data files and track imports in Redis."""
    death_files = list(INGESTION_DIR.glob("death_*.txt"))
    raw_data = []
    imported_files = []
    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
            raw_data.append(content)
        imported_files.append(file_path.name)
    # Store in Redis
    REDIS_CLIENT.set("death_raw", json.dumps(raw_data))
    REDIS_CLIENT.set("imported_death_files", json.dumps(imported_files))


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data():
    """Process raw death data and generate SQL insertion statements."""
    raw_data_str = REDIS_CLIENT.get("death_raw")
    if not raw_data_str:
        raw_data = []
    else:
        raw_data = json.loads(raw_data_str)
    city_geo_path = INGESTION_DIR / "city_geo_loc.csv"
    cities = {}
    if city_geo_path.exists():
        with open(city_geo_path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                cities[row.get('nom_commune', '')] = row

    sql_statements = []
    for record in raw_data:
        # Simplified parsing
        lines = record.strip().split('\n')
        for line in lines:
            parts = line.split('|')
            if len(parts) >= 2:
                name = parts[0].strip()
                city = parts[1].strip()
                sql_statements.append(
                    f"INSERT INTO deaths (name, city) VALUES ('{name.replace(\"'\", \"''\")}', '{city.replace(\"'\", \"''\")}');"
                )
    output_path = SQL_TMP_DIR / "death_insert.sql"
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check() -> bool:
    """Decide whether death-data persistence should proceed."""
    sql_path = SQL_TMP_DIR / "death_insert.sql"
    if not sql_path.exists():
        return False
    return os.path.getsize(sql_path) > 0


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres():
    """Insert death data into PostgreSQL."""
    sql_path = SQL_TMP_DIR / "death_insert.sql"
    if not sql_path.exists():
        return
    with open(sql_path, 'r') as f:
        sql = f.read()
    # In practice: execute sql against POSTGRES_DB


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    REDIS_CLIENT.delete("death_raw")
    sql_path = SQL_TMP_DIR / "death_insert.sql"
    if sql_path.exists():
        sql_path.unlink()


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query():
    """Generate SQL insertion statements for plant data."""
    nuclear_path = STAGING_DIR / "nuclear_clean_datas.csv"
    thermal_path = STAGING_DIR / "thermal_plants_clean.csv"
    sql_statements = []

    if nuclear_path.exists():
        with open(nuclear_path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get('name', '').replace("'", "''")
                plant_type = 'nuclear'
                capacity = row.get('capacity', '0')
                sql_statements.append(
                    f"INSERT INTO power_plants (name, type, capacity) VALUES ('{name}', '{plant_type}', {capacity});"
                )

    if thermal_path.exists():
        with open(thermal_path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get('name', '').replace("'", "''")
                plant_type = 'thermal'
                capacity = row.get('capacity', '0')
                sql_statements.append(
                    f"INSERT INTO power_plants (name, type, capacity) VALUES ('{name}', '{plant_type}', {capacity});"
                )

    output_path = SQL_TMP_DIR / "plant_insert.sql"
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres():
    """Insert plant data into PostgreSQL."""
    sql_path = SQL_TMP_DIR / "plant_insert.sql"
    if not sql_path.exists():
        return
    with open(sql_path, 'r') as f:
        sql = f.read()
    # In practice: execute sql against POSTGRES_DB


# === Flow Definitions ===

@flow
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    # Start ingestion
    start = start_global.submit()

    # Parallel ingestion tasks
    city_geo_future = get_city_code_geo.submit(wait_for=[start])
    nuclear_json_future = get_nuclear_json.submit(wait_for=[start])
    death_list_future = get_death_resource_list.submit(wait_for=[start])
    thermal_json_future = get_thermal_json.submit(wait_for=[start])

    # Dependent tasks
    nuclear_data_future = get_nuclear_data.submit(wait_for=[nuclear_json_future])
    death_resources_future = get_death_resources.submit(wait_for=[death_list_future])
    thermal_data_future = get_thermal_data.submit(wait_for=[thermal_json_future])

    # Wait for all to complete
    city_geo_future.result()
    nuclear_data_future.result()
    death_resources_future.result()
    thermal_data_future.result()


@flow
def staging_pipeline():
    """Execute the staging-stage subgraph for transformation and persistence."""
    # Start staging
    start = start_global.submit()

    # Initial staging tasks (with dependencies)
    nuclear_clean_future = import_nuclear_clean_data.submit(wait_for=[start])
    thermal_clean_future = import_thermal_clean_data.submit(wait_for=[nuclear_clean_future])
    power_table_future = create_power_plants_table.submit(wait_for=[thermal_clean_future])
    death_table_future = create_death_table.submit(wait_for=[start])

    # Death data path
    load_future = load_data_from_ingestion.submit(wait_for=[death_table_future])
    cleanse_future = cleanse_death_data.submit(wait_for=[load_future])
    check_future = death_emptiness_check.submit(wait_for=[cleanse_future])

    # Conditional death persistence
    death_non_empty = check_future.result()
    if death_non_empty:
        store_deaths_future = store_deaths_in_postgres.submit(wait_for=[check_future])
        clean_tmp_future = clean_tmp_death_files.submit(wait_for=[store_deaths_future])
    else:
        clean_tmp_future = clean_tmp_death_files.submit(wait_for=[check_future])

    # Plant data path
    plant_sql_future = create_plant_persist_sql_query.submit(wait_for=[power_table_future])
    store_plants_future = store_plants_in_postgres.submit(wait_for=[plant_sql_future])

    # Wait for all to complete before ending
    clean_tmp_future.result()
    store_plants_future.result()


@flow
def global_dag():
    """Main flow for Government Data Integration Pipeline."""
    start_global()
    ingestion_pipeline()
    staging_pipeline()
    end_global()


if __name__ == '__main__':
    # For manual execution; for scheduling, deploy with:
    # prefect deployment build global_dag.py:global_dag -n global_dag_deployment --cron "..." (schedule as needed)
    global_dag()