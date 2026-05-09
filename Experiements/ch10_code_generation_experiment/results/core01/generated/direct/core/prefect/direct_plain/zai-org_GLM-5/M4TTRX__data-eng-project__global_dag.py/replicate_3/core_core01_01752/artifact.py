"""
Government Data Integration Pipeline
Pipeline ID: M4TTRX__data-eng-project__global_dag.py
Purpose: Process French government death-record and power-plant data through
ingestion, cleansing, SQL generation, and PostgreSQL loading.
"""

import json
import os
import subprocess
from pathlib import Path
from typing import List

import requests
from prefect import flow, task

# Configuration paths
DAGS_DIR = Path("dags")
DATA_DIR = DAGS_DIR / "data"
SQL_DIR = DAGS_DIR / "sql"
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
SQL_TMP_DIR = SQL_DIR / "tmp"

# External URLs
DATA_GOUV_API_BASE = "https://www.data.gouv.fr/api/1/datasets/"
CITY_GEO_URL = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
NUCLEAR_DATASET_URL = f"{DATA_GOUV_API_BASE}63587afc1e8e90e9ce487174/"
THERMAL_DATASET_URL = f"{DATA_GOUV_API_BASE}63587afb1cc488641390f68e/"
DEATH_DATASET_URL = f"{DATA_GOUV_API_BASE}5de8f397634f4164071119c5"

# Database configuration
POSTGRES_CONNECTION_STRING = os.environ.get(
    "POSTGRES_CONNECTION_STRING",
    "postgresql://postgres:postgres@localhost:5432/gov_data"
)
REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT = int(os.environ.get("REDIS_PORT", 6379))


def ensure_directories():
    """Create necessary directories if they don't exist."""
    for directory in [INGESTION_DIR, STAGING_DIR, SQL_TMP_DIR]:
        directory.mkdir(parents=True, exist_ok=True)


# ==================== Top-level Tasks ====================

@task(retries=1, retry_delay_seconds=10)
def start_global() -> str:
    """Start the top-level pipeline."""
    ensure_directories()
    return "started"


@task(retries=1, retry_delay_seconds=10)
def end_global(status: str) -> str:
    """Mark completion of the top-level pipeline."""
    return f"completed with status: {status}"


# ==================== Ingestion Pipeline Tasks ====================

@task(retries=1, retry_delay_seconds=10)
def ingestion_start() -> str:
    """Start the ingestion stage."""
    return "ingestion_started"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo() -> Path:
    """Download city geographic location data using shell command."""
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    cmd = f"curl -sL '{CITY_GEO_URL}' -o '{output_path}'"
    subprocess.run(cmd, shell=True, check=True, capture_output=True)
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json() -> Path:
    """Download nuclear plant metadata using shell command."""
    output_path = INGESTION_DIR / "nuclear_plants.json"
    cmd = f"curl -sL '{NUCLEAR_DATASET_URL}' -o '{output_path}'"
    subprocess.run(cmd, shell=True, check=True, capture_output=True)
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path: Path) -> Path:
    """Extract nuclear plant CSV data from metadata."""
    output_path = INGESTION_DIR / "nuclear.csv"
    
    with open(json_path, 'r') as f:
        data = json.load(f)
    
    resources = data.get('resources', [])
    csv_url = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv' or 'csv' in resource.get('url', '').lower():
            csv_url = resource.get('url')
            break
    
    if csv_url:
        response = requests.get(csv_url, timeout=30)
        response.raise_for_status()
        with open(output_path, 'wb') as f:
            f.write(response.content)
    else:
        with open(output_path, 'w') as f:
            f.write("")
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> Path:
    """Fetch the list of death-data resources."""
    output_path = INGESTION_DIR / "death_resources.json"
    
    response = requests.get(DEATH_DATASET_URL, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path: Path, max_resource: int = 5) -> List[Path]:
    """Download death-data files from the resource list."""
    with open(json_path, 'r') as f:
        data = json.load(f)
    
    resources = data.get('resources', [])[:max_resource]
    downloaded_files = []
    
    for i, resource in enumerate(resources):
        url = resource.get('url')
        if url:
            output_path = INGESTION_DIR / f"death_{i}.txt"
            response = requests.get(url, timeout=60)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                f.write(response.content)
            downloaded_files.append(output_path)
    
    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json() -> Path:
    """Download thermal plant metadata using shell command."""
    output_path = INGESTION_DIR / "thermal_plants.json"
    cmd = f"curl -sL '{THERMAL_DATASET_URL}' -o '{output_path}'"
    subprocess.run(cmd, shell=True, check=True, capture_output=True)
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path: Path) -> Path:
    """Extract thermal plant CSV data from metadata."""
    output_path = INGESTION_DIR / "thermal_plants_.csv"
    
    with open(json_path, 'r') as f:
        data = json.load(f)
    
    resources = data.get('resources', [])
    csv_url = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv' or 'csv' in resource.get('url', '').lower():
            csv_url = resource.get('url')
            break
    
    if csv_url:
        response = requests.get(csv_url, timeout=30)
        response.raise_for_status()
        with open(output_path, 'wb') as f:
            f.write(response.content)
    else:
        with open(output_path, 'w') as f:
            f.write("")
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def ingestion_end(
    city_geo: Path,
    nuclear: Path,
    deaths: List[Path],
    thermal: Path
) -> str:
    """End the ingestion stage."""
    return "ingestion_completed"


# ==================== Staging Pipeline Tasks ====================

@task(retries=1, retry_delay_seconds=10)
def staging_start() -> str:
    """Start the staging stage."""
    return "staging_started"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_path: Path) -> Path:
    """Clean and transform nuclear plant data."""
    import pandas as pd
    
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    
    if nuclear_path.exists() and nuclear_path.stat().st_size > 0:
        df = pd.read_csv(nuclear_path)
        df = df.drop_duplicates()
        df = df.fillna('')
        df.to_csv(output_path, index=False)
    else:
        with open(output_path, 'w') as f:
            f.write("name,type,capacity_mw,location\n")
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_path: Path) -> Path:
    """Clean and transform thermal plant data."""
    import pandas as pd
    
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    
    if thermal_path.exists() and thermal_path.stat().st_size > 0:
        df = pd.read_csv(thermal_path)
        df = df.drop_duplicates()
        df = df.fillna('')
        df.to_csv(output_path, index=False)
    else:
        with open(output_path, 'w') as f:
            f.write("name,type,capacity_mw,location\n")
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> str:
    """Create the power plants table in PostgreSQL."""
    import psycopg2
    
    create_sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity_mw FLOAT,
        location VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    try:
        with conn.cursor() as cur:
            cur.execute(create_sql)
        conn.commit()
    finally:
        conn.close()
    
    return "power_plants_table_created"


@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> str:
    """Create the deaths table in PostgreSQL."""
    import psycopg2
    
    create_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        date_of_death DATE,
        location VARCHAR(255),
        age INT,
        cause VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    try:
        with conn.cursor() as cur:
            cur.execute(create_sql)
        conn.commit()
    finally:
        conn.close()
    
    return "deaths_table_created"


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[Path]) -> str:
    """Load death-data files and track imports in Redis."""
    import redis
    
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    
    all_death_data = []
    imported_files = []
    
    for file_path in death_files:
        if file_path.exists():
            with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
                content = f.read()
                all_death_data.append(content)
                imported_files.append(str(file_path))
    
    r.set('death_raw', json.dumps(all_death_data))
    r.set('imported_death_files', json.dumps(imported_files))
    
    return "death_data_loaded_to_redis"


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: Path) -> Path:
    """Process raw death data and generate SQL insertion statements."""
    import redis
    
    output_path = SQL_TMP_DIR / "death_insert.sql"
    SQL_TMP_DIR.mkdir(parents=True, exist_ok=True)
    
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    
    death_data_json = r.get('death_raw')
    death_data = json.loads(death_data_json) if death_data_json else []
    
    insert_statements = []
    for data in death_data:
        lines = data.split('\n') if isinstance(data, str) else []
        for line in lines:
            if line.strip():
                safe_line = line.strip().replace("'", "''")
                insert_sql = f"INSERT INTO deaths (name, date_of_death, location, age, cause) VALUES ('{safe_line}', CURRENT_DATE, 'Unknown', 0, 'Unknown');"
                insert_statements.append(insert_sql)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path: Path) -> bool:
    """Decide whether death-data persistence should proceed."""
    if not sql_path.exists():
        return False
    
    with open(sql_path, 'r') as f:
        content = f.read().strip()
    
    has_data = len(content) > 0 and 'INSERT' in content
    return has_data


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path: Path) -> str:
    """Insert death data into PostgreSQL."""
    import psycopg2
    
    with open(sql_path, 'r') as f:
        sql_content = f.read()
    
    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    try:
        with conn.cursor() as cur:
            for statement in sql_content.split(';'):
                if statement.strip():
                    cur.execute(statement)
        conn.commit()
    finally:
        conn.close()
    
    return "deaths_stored_in_postgres"


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(sql_path: Path) -> str:
    """Clean temporary death-data artifacts."""
    import redis
    
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    
    r.delete('death_raw')
    r.delete('imported_death_files')
    
    if sql_path.exists():
        sql_path.unlink()
    
    return "death_temp_files_cleaned"


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_path: Path, thermal_path: Path) -> Path:
    """Generate SQL insertion statements for plant data."""
    import pandas as pd
    
    output_path = SQL_TMP_DIR / "plant_insert.sql"
    SQL_TMP_DIR.mkdir(parents=True, exist_ok=True)
    
    insert_statements = []
    
    if nuclear_path.exists() and nuclear_path.stat().st_size > 0:
        nuclear_df = pd.read_csv(nuclear_path)
        for _, row in nuclear_df.iterrows():
            name = str(row.iloc[0] if len(row) > 0 else 'Unknown').replace("'", "''")
            capacity = float(row.get('capacity', row.get('puissance', 0))) if 'capacity' in row or 'puissance' in row else 0
            insert_sql = f"INSERT INTO power_plants (name, type, capacity_mw, location) VALUES ('{name}', 'nuclear', {capacity}, 'France');"
            insert_statements.append(insert_sql)
    
    if thermal_path.exists() and thermal_path.stat().st_size > 0:
        thermal_df = pd.read_csv(thermal_path)
        for _, row in thermal_df.iterrows():
            name = str(row.iloc[0] if len(row) > 0 else 'Unknown').replace("'", "''")
            capacity = float(row.get('capacity', row.get('puissance', 0))) if 'capacity' in row or 'puissance' in row else 0
            insert_sql = f"INSERT INTO power_plants (name, type, capacity_mw, location) VALUES ('{name}', 'thermal', {capacity}, 'France');"
            insert_statements.append(insert_sql)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    return output_path


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path: Path) -> str:
    """Insert plant data into PostgreSQL."""
    import psycopg2
    
    with open(sql_path, 'r') as f:
        sql_content = f.read()
    
    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    try:
        with conn.cursor() as cur:
            for statement in sql_content.split(';'):
                if statement.strip():
                    cur.execute(statement)
        conn.commit()
    finally:
        conn.close()
    
    return "plants_stored_in_postgres"


@task(retries=1, retry_delay_seconds=10)
def staging_end() -> str:
    """End the staging stage."""
    return "staging_completed"


# ==================== Subflows ====================

@flow(name="ingestion_pipeline")
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    ingestion_start()
    
    # Parallel downloads using submit
    city_geo_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_resource_list_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()
    
    # Sequential: nuclear_json -> nuclear_data
    nuclear_json_path = nuclear_json_future.result()
    nuclear_data_future = get_nuclear_data.submit(nuclear_json_path)
    
    # Sequential: death_resource_list -> death_resources
    death_resource_list_path = death_resource_list_future.result()
    death_resources_future = get_death_resources.submit(death_resource_list_path)
    
    # Sequential: thermal_json -> thermal_data
    thermal_json_path = thermal_json_future.result()
    thermal_data_future = get_thermal_data.submit(thermal_json_path)
    
    # Gather all results
    city_geo_path = city_geo_future.result()
    nuclear_path = nuclear_data_future.result()
    death_files = death_resources_future.result()
    thermal_path = thermal_data_future.result()
    
    return ingestion_end(city_geo_path, nuclear_path, death_files, thermal_path)


@flow(name="staging_pipeline")
def staging_pipeline():
    """Execute the staging-stage subgraph for transformation and persistence."""
    staging_start()
    
    # Parallel initial tasks: import_nuclear, create_death_table
    nuclear_clean_future = import_nuclear_clean_data.submit(INGESTION_DIR / "nuclear.csv")
    death_table_future = create_death_table.submit()
    
    # Sequential chain: nuclear_clean -> thermal_clean -> create_plants_table
    nuclear_clean_path = nuclear_clean_future.result()
    thermal_clean_path = import_thermal_clean_data(INGESTION_DIR / "thermal_plants_.csv")
    create_power_plants_table.submit()
    
    # Death path: create_death_table -> load_data -> cleanse -> emptiness_check
    death_table_future.result()
    death_files = list(INGESTION_DIR.glob("death_*.txt"))
    load_data_from_ingestion.submit(death_files).result()
    
    city_geo_path = INGESTION_DIR / "city_geo_loc.csv"
    death_sql_path = cleanse_death_data.submit(city_geo_path).result()
    
    should_persist = death_emptiness_check.submit(death_sql_path).result()
    
    # Conditional branch for death data persistence
    if should_persist:
        store_deaths_in_postgres.submit(death_sql_path).result()
        clean_tmp_death_files.submit(death_sql_path).result()
    
    # Plant path continuation
    plant_sql_path = create_plant_persist_sql_query.submit(
        nuclear_clean_path, thermal_clean_path
    ).result()
    store_plants_in_postgres.submit(plant_sql_path).result()
    
    return staging_end()


# ==================== Main Flow ====================

@flow(name="global_dag")
def global_dag():
    """
    Government Data Integration Pipeline
    
    Process French government death-record and power-plant data through
    ingestion, cleansing, SQL generation, and PostgreSQL loading.
    
    Schedule: Manual execution (no automatic scheduling configured).
    For deployment scheduling, use:
      prefect deployment build global_dag.py:global_dag --name "global-dag-deployment"
      prefect deployment apply global_dag-deployment.yaml
    """
    start_global()
    ingestion_pipeline()
    staging_result = staging_pipeline()
    return end_global(staging_result)


if __name__ == '__main__':
    global_dag()