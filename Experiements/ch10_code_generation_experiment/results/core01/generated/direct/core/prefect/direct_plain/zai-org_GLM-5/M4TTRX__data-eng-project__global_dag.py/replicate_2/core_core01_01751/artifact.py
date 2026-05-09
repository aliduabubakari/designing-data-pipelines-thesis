"""
Government Data Integration Pipeline
Pipeline ID: M4TTRX__data-eng-project__global_dag.py
"""

import json
import os
import subprocess
from pathlib import Path
from typing import List

import requests
from prefect import flow, task

# Configuration
DAGS_DIR = Path("dags")
DATA_DIR = DAGS_DIR / "data"
SQL_DIR = DAGS_DIR / "sql"
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
SQL_TMP_DIR = SQL_DIR / "tmp"

# URLs
DATA_GOUV_API_BASE = "https://www.data.gouv.fr/api/1/datasets/"
CITY_GEO_URL = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
NUCLEAR_DATASET_URL = f"{DATA_GOUV_API_BASE}63587afc1e8e90e9ce487174/"
DEATH_DATASET_URL = f"{DATA_GOUV_API_BASE}5de8f397634f4164071119c5"
THERMAL_DATASET_URL = f"{DATA_GOUV_API_BASE}6357afb1cc488641390f68e/"

# Database configuration
POSTGRES_CONNECTION_STRING = os.getenv(
    "POSTGRES_CONNECTION_STRING",
    "postgresql://postgres:postgres@localhost:5432/government_data"
)
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))


def ensure_directories():
    """Create necessary directories if they don't exist."""
    for directory in [INGESTION_DIR, STAGING_DIR, SQL_TMP_DIR]:
        directory.mkdir(parents=True, exist_ok=True)


# ============================================================================
# Top-Level Marker Tasks
# ============================================================================

@task(retries=1, retry_delay_seconds=10)
def start_global() -> str:
    """Start the top-level pipeline."""
    ensure_directories()
    print("Starting global_dag pipeline...")
    return "global_started"


@task(retries=1, retry_delay_seconds=10)
def end_global() -> str:
    """Mark completion of the top-level pipeline."""
    print("Completed global_dag pipeline.")
    return "global_completed"


# ============================================================================
# Ingestion Pipeline Tasks
# ============================================================================

@task(retries=1, retry_delay_seconds=10)
def ingestion_start() -> str:
    """Start the ingestion stage."""
    print("Starting ingestion_pipeline...")
    return "ingestion_started"


@task(retries=1, retry_delay_seconds=10)
def ingestion_end() -> str:
    """End the ingestion stage."""
    print("Completed ingestion_pipeline.")
    return "ingestion_completed"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo() -> Path:
    """Download city geographic location data using shell command."""
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    ensure_directories()

    cmd = f"curl -s -L -o {output_path} '{CITY_GEO_URL}'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)

    if result.returncode != 0:
        raise RuntimeError(f"Failed to download city geo data: {result.stderr}")

    print(f"Downloaded city geo data to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json() -> Path:
    """Download nuclear plant metadata using shell command."""
    output_path = INGESTION_DIR / "nuclear_plants.json"
    ensure_directories()

    cmd = f"curl -s -L -o {output_path} '{NUCLEAR_DATASET_URL}'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)

    if result.returncode != 0:
        raise RuntimeError(f"Failed to download nuclear JSON: {result.stderr}")

    print(f"Downloaded nuclear metadata to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path: Path) -> Path:
    """Extract nuclear plant CSV data from metadata."""
    output_path = INGESTION_DIR / "nuclear.csv"

    with open(json_path, 'r') as f:
        metadata = json.load(f)

    resources = metadata.get('resources', [])
    csv_url = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url') or resource.get('download_url')
            break

    if not csv_url and resources:
        csv_url = resources[0].get('url') or resources[0].get('download_url')

    if csv_url:
        response = requests.get(csv_url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            f.write(response.text)
        print(f"Extracted nuclear data to {output_path}")
    else:
        output_path.touch()
        print(f"No nuclear CSV resource found, created empty {output_path}")

    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> Path:
    """Fetch the list of death-data resources."""
    output_path = INGESTION_DIR / "death_resources.json"
    ensure_directories()

    response = requests.get(DEATH_DATASET_URL, timeout=60)
    response.raise_for_status()

    with open(output_path, 'w') as f:
        json.dump(response.json(), f)

    print(f"Downloaded death resource list to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path: Path, max_resource: int = 5) -> List[Path]:
    """Download death-data files from the resource list."""
    ensure_directories()

    with open(json_path, 'r') as f:
        metadata = json.load(f)

    resources = metadata.get('resources', [])[:max_resource]
    downloaded_files = []

    for i, resource in enumerate(resources):
        url = resource.get('url') or resource.get('download_url')
        if url:
            output_path = INGESTION_DIR / f"death_{i}.txt"
            response = requests.get(url, timeout=120)
            response.raise_for_status()
            with open(output_path, 'w') as f:
                f.write(response.text)
            downloaded_files.append(output_path)
            print(f"Downloaded death resource {i} to {output_path}")

    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json() -> Path:
    """Download thermal plant metadata using shell command."""
    output_path = INGESTION_DIR / "thermal_plants.json"
    ensure_directories()

    cmd = f"curl -s -L -o {output_path} '{THERMAL_DATASET_URL}'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)

    if result.returncode != 0:
        raise RuntimeError(f"Failed to download thermal JSON: {result.stderr}")

    print(f"Downloaded thermal metadata to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path: Path) -> Path:
    """Extract thermal plant CSV data from metadata."""
    output_path = INGESTION_DIR / "thermal_plants_.csv"

    with open(json_path, 'r') as f:
        metadata = json.load(f)

    resources = metadata.get('resources', [])
    csv_url = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url') or resource.get('download_url')
            break

    if not csv_url and resources:
        csv_url = resources[0].get('url') or resources[0].get('download_url')

    if csv_url:
        response = requests.get(csv_url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            f.write(response.text)
        print(f"Extracted thermal data to {output_path}")
    else:
        output_path.touch()
        print(f"No thermal CSV resource found, created empty {output_path}")

    return output_path


# ============================================================================
# Staging Pipeline Tasks
# ============================================================================

@task(retries=1, retry_delay_seconds=10)
def staging_start() -> str:
    """Start the staging stage."""
    print("Starting staging_pipeline...")
    return "staging_started"


@task(retries=1, retry_delay_seconds=10)
def staging_end() -> str:
    """End the staging stage."""
    print("Completed staging_pipeline.")
    return "staging_completed"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(input_path: Path) -> Path:
    """Clean and transform nuclear plant data."""
    import csv
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    ensure_directories()

    rows = []
    if input_path.exists():
        with open(input_path, 'r', newline='', encoding='utf-8') as infile:
            reader = csv.DictReader(infile)
            rows = list(reader)

    with open(output_path, 'w', newline='', encoding='utf-8') as outfile:
        if rows:
            writer = csv.DictWriter(outfile, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)

    print(f"Cleaned nuclear data saved to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(input_path: Path) -> Path:
    """Clean and transform thermal plant data."""
    import csv
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    ensure_directories()

    rows = []
    if input_path.exists():
        with open(input_path, 'r', newline='', encoding='utf-8') as infile:
            reader = csv.DictReader(infile)
            rows = list(reader)

    with open(output_path, 'w', newline='', encoding='utf-8') as outfile:
        if rows:
            writer = csv.DictWriter(outfile, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)

    print(f"Cleaned thermal data saved to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> str:
    """Create the power plants table in PostgreSQL."""
    import psycopg2

    create_sql_path = SQL_DIR / "create_power_plant_table.sql"

    if create_sql_path.exists():
        with open(create_sql_path, 'r') as f:
            sql = f.read()
    else:
        sql = """
        CREATE TABLE IF NOT EXISTS power_plants (
            id SERIAL PRIMARY KEY,
            name VARCHAR(255),
            type VARCHAR(50),
            capacity_mw DECIMAL(10, 2),
            location VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """

    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        conn.commit()
        print("Created power_plants table")
        return "power_plants_table_created"
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> str:
    """Create the deaths table in PostgreSQL."""
    import psycopg2

    create_sql_path = SQL_DIR / "create_death_table.sql"

    if create_sql_path.exists():
        with open(create_sql_path, 'r') as f:
            sql = f.read()
    else:
        sql = """
        CREATE TABLE IF NOT EXISTS deaths (
            id SERIAL PRIMARY KEY,
            name VARCHAR(255),
            date_of_death DATE,
            location VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """

    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        conn.commit()
        print("Created deaths table")
        return "deaths_table_created"
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[Path]) -> str:
    """Load death-data files and track imports in Redis."""
    import redis

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    all_data = []
    imported_files = []

    for file_path in death_files:
        if file_path.exists():
            with open(file_path, 'r', encoding='utf-8') as f:
                content = f.read()
                all_data.append(content)
                imported_files.append(str(file_path))

    r.set('death_raw', json.dumps(all_data))
    r.set('imported_death_files', json.dumps(imported_files))

    print(f"Loaded {len(death_files)} death files into Redis")
    return "death_data_loaded"


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: Path) -> Path:
    """Process raw death data and generate SQL insertion statements."""
    import csv
    import redis

    output_path = SQL_TMP_DIR / "death_insert.sql"
    ensure_directories()

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    raw_data = json.loads(r.get('death_raw') or '[]')

    city_geo = {}
    if city_geo_path.exists():
        with open(city_geo_path, 'r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                code = row.get('code') or row.get('insee_code') or row.get('commune_code', '')
                city_geo[code] = row

    sql_statements = ["INSERT INTO deaths (name, date_of_death, location) VALUES"]
    values = []

    for data in raw_data:
        for line in str(data).split('\n')[:100]:
            if line.strip():
                values.append(f"('{line[:50].replace(chr(39), chr(39)+chr(39))}', CURRENT_DATE, 'Unknown')")

    if values:
        sql_statements.append(',\n'.join(values) + ';')
    else:
        sql_statements.append("('', CURRENT_DATE, 'Unknown');")

    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))

    print(f"Generated death SQL at {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path: Path) -> bool:
    """Decide whether death-data persistence should proceed."""
    if not sql_path.exists():
        return False

    with open(sql_path, 'r') as f:
        content = f.read()

    has_data = len(content.strip()) > 50 and 'VALUES' in content

    print(f"Death emptiness check: {'proceed' if has_data else 'skip'}")
    return has_data


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path: Path) -> str:
    """Insert death data into PostgreSQL."""
    import psycopg2

    with open(sql_path, 'r') as f:
        sql = f.read()

    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        conn.commit()
        print("Inserted death data into PostgreSQL")
        return "deaths_inserted"
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(sql_path: Path) -> str:
    """Clean temporary death-data artifacts."""
    import redis

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    r.delete('death_raw')
    r.delete('imported_death_files')

    if sql_path.exists():
        sql_path.unlink()

    print("Cleaned temporary death files")
    return "death_temp_cleaned"


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_path: Path, thermal_path: Path) -> Path:
    """Generate SQL insertion statements for plant data."""
    import csv

    output_path = SQL_TMP_DIR / "plant_insert.sql"
    ensure_directories()

    sql_statements = ["INSERT INTO power_plants (name, type, capacity_mw, location) VALUES"]
    values = []

    if nuclear_path.exists():
        with open(nuclear_path, 'r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get('name', row.get('nom', 'Unknown'))[:255]
                capacity = row.get('capacity', row.get('puissance', '0'))
                location = row.get('location', row.get('commune', 'Unknown'))[:255]
                values.append(f"('{name.replace(chr(39), chr(39)+chr(39))}', 'nuclear', {capacity}, '{location.replace(chr(39), chr(39)+chr(39))}')")

    if thermal_path.exists():
        with open(thermal_path, 'r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get('name', row.get('nom', 'Unknown'))[:255]
                capacity = row.get('capacity', row.get('puissance', '0'))
                location = row.get('location', row.get('commune', 'Unknown'))[:255]
                values.append(f"('{name.replace(chr(39), chr(39)+chr(39))}', 'thermal', {capacity}, '{location.replace(chr(39), chr(39)+chr(39))}')")

    if values:
        sql_statements.append(',\n'.join(values) + ';')
    else:
        sql_statements.append("('', 'unknown', 0, 'Unknown');")

    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))

    print(f"Generated plant SQL at {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path: Path) -> str:
    """Insert plant data into PostgreSQL."""
    import psycopg2

    with open(sql_path, 'r') as f:
        sql = f.read()

    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        conn.commit()
        print("Inserted plant data into PostgreSQL")
        return "plants_inserted"
    finally:
        conn.close()


# ============================================================================
# Subflow: Ingestion Pipeline
# ============================================================================

@flow(name="ingestion_pipeline")
def ingestion_pipeline_flow():
    """Execute the ingestion-stage subgraph."""
    start = ingestion_start.submit()

    city_geo_future = get_city_code_geo.submit(wait_for=[start])
    nuclear_json_future = get_nuclear_json.submit(wait_for=[start])
    death_resource_list_future = get_death_resource_list.submit(wait_for=[start])
    thermal_json_future = get_thermal_json.submit(wait_for=[start])

    nuclear_data_future = get_nuclear_data.submit(
        json_path=nuclear_json_future,
        wait_for=[nuclear_json_future]
    )

    death_resources_future = get_death_resources.submit(
        json_path=death_resource_list_future,
        wait_for=[death_resource_list_future]
    )

    thermal_data_future = get_thermal_data.submit(
        json_path=thermal_json_future,
        wait_for=[thermal_json_future]
    )

    ingestion_end.submit(wait_for=[
        city_geo_future,
        nuclear_data_future,
        death_resources_future,
        thermal_data_future
    ])

    return {
        "city_geo": city_geo_future.result(),
        "nuclear_data": nuclear_data_future.result(),
        "death_resources": death_resources_future.result(),
        "thermal_data": thermal_data_future.result()
    }


# ============================================================================
# Subflow: Staging Pipeline
# ============================================================================

@flow(name="staging_pipeline")
def staging_pipeline_flow(
    city_geo_path: Path,
    death_files: List[Path],
    nuclear_path: Path,
    thermal_path: Path
):
    """Execute the staging-stage subgraph for transformation and persistence."""
    start = staging_start.submit()

    nuclear_clean_future = import_nuclear_clean_data.submit(
        input_path=nuclear_path,
        wait_for=[start]
    )

    thermal_clean_future = import_thermal_clean_data.submit(
        input_path=thermal_path,
        wait_for=[nuclear_clean_future]
    )

    power_plants_table_future = create_power_plants_table.submit(
        wait_for=[thermal_clean_future]
    )

    plant_sql_future = create_plant_persist_sql_query.submit(
        nuclear_path=nuclear_clean_future,
        thermal_path=thermal_clean_future,
        wait_for=[power_plants_table_future]
    )

    store_plants_future = store_plants_in_postgres.submit(
        sql_path=plant_sql_future,
        wait_for=[plant_sql_future]
    )

    death_table_future = create_death_table.submit(wait_for=[start])

    load_data_future = load_data_from_ingestion.submit(
        death_files=death_files,
        wait_for=[death_table_future]
    )

    cleanse_future = cleanse_death_data.submit(
        city_geo_path=city_geo_path,
        wait_for=[load_data_future]
    )

    emptiness_check_future = death_emptiness_check.submit(
        sql_path=cleanse_future,
        wait_for=[cleanse_future]
    )

    should_persist = emptiness_check_future.result()

    if should_persist:
        store_deaths_future = store_deaths_in_postgres.submit(
            sql_path=cleanse_future,
            wait_for=[emptiness_check_future]
        )
        clean_tmp_future = clean_tmp_death_files.submit(
            sql_path=cleanse_future,
            wait_for=[store_deaths_future]
        )
        staging_end.submit(wait_for=[store_plants_future, clean_tmp_future])
    else:
        staging_end.submit(wait_for=[store_plants_future])

    return "staging_completed"


# ============================================================================
# Main Flow: Global DAG
# ============================================================================

@flow(name="global_dag")
def global_dag():
    """
    Government Data Integration Pipeline

    Process French government death-record and power-plant data through
    ingestion, cleansing, SQL generation, and PostgreSQL loading.
    """
    start_global.submit()

    ingestion_results = ingestion_pipeline_flow()

    staging_results = staging_pipeline_flow(
        city_geo_path=ingestion_results["city_geo"],
        death_files=ingestion_results["death_resources"],
        nuclear_path=ingestion_results["nuclear_data"],
        thermal_path=ingestion_results["thermal_data"]
    )

    end_global.submit(wait_for=[staging_results])

    return "pipeline_completed"


if __name__ == '__main__':
    # For deployment scheduling, use:
    # prefect deployment build global_dag:global_dag --cron "0 0 * * *" --apply
    # prefect deployment run global_dag/global_dag
    global_dag()