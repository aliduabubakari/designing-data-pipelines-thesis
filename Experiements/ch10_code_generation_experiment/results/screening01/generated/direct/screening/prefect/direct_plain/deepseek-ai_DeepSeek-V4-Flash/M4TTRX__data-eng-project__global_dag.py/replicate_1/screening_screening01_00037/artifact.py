import json
import os
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

import redis
import requests
from prefect import flow, task
from prefect.tasks import task_input_mapping


# ---------------------------------------------------------------------------
# Constants / Configuration
# ---------------------------------------------------------------------------
BASE_DIR = Path("dags")
INGESTION_DIR = BASE_DIR / "data" / "ingestion"
STAGING_DIR = BASE_DIR / "data" / "staging"
SQL_DIR = BASE_DIR / "sql"
TMP_SQL_DIR = SQL_DIR / "tmp"

CITY_GEO_URL = (
    "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux"
    "/20200309-131459/communes-departement-region.csv"
)
NUCLEAR_API_URL = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
THERMAL_API_URL = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
DEATH_API_URL = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"

POSTGRES_CONNECTION_PARAMS = {
    "host": "localhost",
    "port": 5432,
    "dbname": "postgres",
    "user": "postgres",
    "password": "postgres",
}
REDIS_HOST = "localhost"
REDIS_PORT = 6379

MAX_DEATH_RESOURCES = 5


# ---------------------------------------------------------------------------
# Helper utilities
# ---------------------------------------------------------------------------
def _ensure_dirs():
    """Create required directories if they don't exist."""
    for d in [INGESTION_DIR, STAGING_DIR, SQL_DIR, TMP_SQL_DIR]:
        d.mkdir(parents=True, exist_ok=True)


def _run_shell(cmd: str, cwd: Optional[Path] = None) -> str:
    """Run a shell command and return stdout."""
    result = subprocess.run(
        cmd, shell=True, capture_output=True, text=True, cwd=cwd or BASE_DIR
    )
    result.check_returncode()
    return result.stdout.strip()


def _get_redis_client() -> redis.Redis:
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def _execute_sql_file(filepath: Path):
    """Execute a SQL file against PostgreSQL using psql."""
    conn_str = (
        f"postgresql://{POSTGRES_CONNECTION_PARAMS['user']}:"
        f"{POSTGRES_CONNECTION_PARAMS['password']}@"
        f"{POSTGRES_CONNECTION_PARAMS['host']}:"
        f"{POSTGRES_CONNECTION_PARAMS['port']}/"
        f"{POSTGRES_CONNECTION_PARAMS['dbname']}"
    )
    cmd = f"psql {conn_str} -f {filepath}"
    _run_shell(cmd)


# ---------------------------------------------------------------------------
# Ingestion Pipeline Tasks
# ---------------------------------------------------------------------------
@task(retries=1, retry_delay_seconds=10)
def ingestion_start() -> str:
    """Start the ingestion stage."""
    _ensure_dirs()
    return "ingestion_started"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo() -> str:
    """Download city geographic location data."""
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    cmd = f"curl -s -o {output_path} '{CITY_GEO_URL}'"
    _run_shell(cmd)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json() -> str:
    """Download nuclear plant metadata."""
    output_path = INGESTION_DIR / "nuclear_plants.json"
    cmd = f"curl -s -o {output_path} '{NUCLEAR_API_URL}'"
    _run_shell(cmd)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: str) -> str:
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, "r") as f:
        data = json.load(f)

    # Find the CSV resource URL
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource["url"]
            break

    if not csv_url:
        raise ValueError("No CSV resource found in nuclear metadata")

    output_path = INGESTION_DIR / "nuclear.csv"
    resp = requests.get(csv_url)
    resp.raise_for_status()
    with open(output_path, "wb") as f:
        f.write(resp.content)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> str:
    """Fetch the list of death-data resources."""
    output_path = INGESTION_DIR / "death_resources.json"
    resp = requests.get(DEATH_API_URL)
    resp.raise_for_status()
    with open(output_path, "w") as f:
        json.dump(resp.json(), f)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resources_path: str) -> List[str]:
    """Download death-data files from the resource list."""
    with open(death_resources_path, "r") as f:
        data = json.load(f)

    resources = data.get("resources", [])
    downloaded = []
    for i, resource in enumerate(resources[:MAX_DEATH_RESOURCES]):
        url = resource.get("url")
        if not url:
            continue
        output_path = INGESTION_DIR / f"death_{i}.txt"
        resp = requests.get(url)
        resp.raise_for_status()
        with open(output_path, "wb") as f:
            f.write(resp.content)
        downloaded.append(str(output_path))
    return downloaded


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json() -> str:
    """Download thermal plant metadata."""
    output_path = INGESTION_DIR / "thermal_plants.json"
    cmd = f"curl -s -o {output_path} '{THERMAL_API_URL}'"
    _run_shell(cmd)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: str) -> str:
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, "r") as f:
        data = json.load(f)

    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource["url"]
            break

    if not csv_url:
        raise ValueError("No CSV resource found in thermal metadata")

    output_path = INGESTION_DIR / "thermal_plants_.csv"
    resp = requests.get(csv_url)
    resp.raise_for_status()
    with open(output_path, "wb") as f:
        f.write(resp.content)
    return str(output_path)


@task
def ingestion_end() -> str:
    """End the ingestion stage."""
    return "ingestion_completed"


# ---------------------------------------------------------------------------
# Staging Pipeline Tasks
# ---------------------------------------------------------------------------
@task
def staging_start() -> str:
    """Start the staging stage."""
    return "staging_started"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_path: str) -> str:
    """Clean and transform nuclear plant data."""
    import pandas as pd

    df = pd.read_csv(nuclear_csv_path)
    # Basic cleaning: drop duplicates, strip whitespace
    df = df.drop_duplicates()
    df = df.apply(lambda x: x.str.strip() if x.dtype == "object" else x)

    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    df.to_csv(output_path, index=False)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_path: str) -> str:
    """Clean and transform thermal plant data."""
    import pandas as pd

    df = pd.read_csv(thermal_csv_path)
    df = df.drop_duplicates()
    df = df.apply(lambda x: x.str.strip() if x.dtype == "object" else x)

    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    df.to_csv(output_path, index=False)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> str:
    """Create the power plants table."""
    sql_file = SQL_DIR / "create_power_plant_table.sql"
    if not sql_file.exists():
        # Create default table if SQL file doesn't exist
        sql_file.parent.mkdir(parents=True, exist_ok=True)
        with open(sql_file, "w") as f:
            f.write(
                """
                CREATE TABLE IF NOT EXISTS power_plants (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255),
                    type VARCHAR(50),
                    capacity_mw FLOAT,
                    latitude FLOAT,
                    longitude FLOAT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
    _execute_sql_file(sql_file)
    return "power_plants_table_created"


@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> str:
    """Create the deaths table."""
    sql_file = SQL_DIR / "create_death_table.sql"
    if not sql_file.exists():
        sql_file.parent.mkdir(parents=True, exist_ok=True)
        with open(sql_file, "w") as f:
            f.write(
                """
                CREATE TABLE IF NOT EXISTS deaths (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255),
                    date_of_death DATE,
                    place_of_death VARCHAR(255),
                    city_code VARCHAR(10),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
    _execute_sql_file(sql_file)
    return "death_table_created"


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[str]) -> str:
    """Load death-data files and track imports in Redis."""
    r = _get_redis_client()
    all_data = []
    imported_files = []

    for filepath in death_files:
        with open(filepath, "r") as f:
            content = f.read()
        all_data.append(content)
        imported_files.append(filepath)

    # Store in Redis
    r.set("death_raw", "\n".join(all_data))
    r.set("imported_death_files", json.dumps(imported_files))
    return "death_data_loaded"


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data() -> str:
    """Process raw death data and generate SQL insertion statements."""
    r = _get_redis_client()
    raw_data = r.get("death_raw")
    if not raw_data:
        raise ValueError("No death data found in Redis")

    # Load city geo data for city code mapping
    geo_path = INGESTION_DIR / "city_geo_loc.csv"
    city_map = {}
    if geo_path.exists():
        import csv
        with open(geo_path, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_map[row.get("Code_commune", "")] = row.get("Nom_commune", "")

    # Generate SQL insert statements
    lines = raw_data.strip().split("\n")
    sql_lines = []
    for line in lines:
        if not line.strip():
            continue
        parts = line.split(",")
        if len(parts) >= 3:
            name = parts[0].strip().replace("'", "''")
            date_str = parts[1].strip()
            place = parts[2].strip().replace("'", "''")
            city_code = parts[3].strip() if len(parts) > 3 else ""
            sql_lines.append(
                f"INSERT INTO deaths (name, date_of_death, place_of_death, city_code) "
                f"VALUES ('{name}', '{date_str}', '{place}', '{city_code}');"
            )

    output_path = TMP_SQL_DIR / "death_insert.sql"
    with open(output_path, "w") as f:
        f.write("\n".join(sql_lines))
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(death_sql_path: str) -> bool:
    """Decide whether death-data persistence should proceed."""
    if not os.path.exists(death_sql_path):
        return False
    with open(death_sql_path, "r") as f:
        content = f.read().strip()
    return len(content) > 0


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(death_sql_path: str) -> str:
    """Insert death data into PostgreSQL."""
    _execute_sql_file(Path(death_sql_path))
    return "deaths_stored"


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files() -> str:
    """Clean temporary death-data artifacts."""
    r = _get_redis_client()
    r.delete("death_raw")
    r.delete("imported_death_files")

    # Clean up temp SQL files
    tmp_dir = TMP_SQL_DIR
    death_sql = tmp_dir / "death_insert.sql"
    if death_sql.exists():
        death_sql.unlink()
    return "tmp_files_cleaned"


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(
    thermal_clean_path: str, nuclear_clean_path: str
) -> str:
    """Generate SQL insertion statements for plant data."""
    import pandas as pd

    thermal_df = pd.read_csv(thermal_clean_path)
    nuclear_df = pd.read_csv(nuclear_clean_path)
    combined = pd.concat([thermal_df, nuclear_df], ignore_index=True)

    sql_lines = []
    for _, row in combined.iterrows():
        name = str(row.get("name", "")).replace("'", "''")
        ptype = str(row.get("type", "")).replace("'", "''")
        capacity = row.get("capacity_mw", 0)
        lat = row.get("latitude", 0)
        lon = row.get("longitude", 0)
        sql_lines.append(
            f"INSERT INTO power_plants (name, type, capacity_mw, latitude, longitude) "
            f"VALUES ('{name}', '{ptype}', {capacity}, {lat}, {lon});"
        )

    output_path = TMP_SQL_DIR / "plant_insert.sql"
    with open(output_path, "w") as f:
        f.write("\n".join(sql_lines))
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(plant_sql_path: str) -> str:
    """Insert plant data into PostgreSQL."""
    _execute_sql_file(Path(plant_sql_path))
    return "plants_stored"


@task
def staging_end() -> str:
    """End the staging stage."""
    return "staging_completed"


# ---------------------------------------------------------------------------
# Top-level flow
# ---------------------------------------------------------------------------
@flow(name="global_dag")
def global_dag():
    """Government Data Integration Pipeline."""
    # Start
    start_token = ingestion_start()

    # Ingestion stage - parallel downloads
    city_geo_future = get_city_code_geo.submit(wait_for=[start_token])
    nuclear_json_future = get_nuclear_json.submit(wait_for=[start_token])
    death_list_future = get_death_resource_list.submit(wait_for=[start_token])
    thermal_json_future = get_thermal_json.submit(wait_for=[start_token])

    # Process downloaded data
    nuclear_data_future = get_nuclear_data.submit(
        nuclear_json_future.result(), wait_for=[nuclear_json_future]
    )
    death_resources_future = get_death_resources.submit(
        death_list_future.result(), wait_for=[death_list_future]
    )
    thermal_data_future = get_thermal_data.submit(
        thermal_json_future.result(), wait_for=[thermal_json_future]
    )

    # Wait for all ingestion tasks to complete
    ingestion_complete = ingestion_end.submit(
        wait_for=[
            city_geo_future,
            nuclear_data_future,
            death_resources_future,
            thermal_data_future,
        ]
    )

    # Staging stage
    staging_token = staging_start.submit(wait_for=[ingestion_complete])

    # Parallel staging tasks
    nuclear_clean_future = import_nuclear_clean_data.submit(
        nuclear_data_future.result(), wait_for=[staging_token]
    )
    thermal_clean_future = import_thermal_clean_data.submit(
        thermal_data_future.result(), wait_for=[staging_token]
    )
    create_plants_table_future = create_power_plants_table.submit(
        wait_for=[staging_token]
    )
    create_death_table_future = create_death_table.submit(wait_for=[staging_token])

    # Death data pipeline
    load_death_future = load_data_from_ingestion.submit(
        death_resources_future.result(), wait_for=[create_death_table_future]
    )
    cleanse_death_future = cleanse_death_data.submit(wait_for=[load_death_future])
    emptiness_check_future = death_emptiness_check.submit(
        cleanse_death_future.result(), wait_for=[cleanse_death_future]
    )

    # Conditional branch for death data
    store_deaths_future = store_deaths_in_postgres.submit(
        cleanse_death_future.result(),
        wait_for=[cleanse_death_future, emptiness_check_future],
    )
    clean_tmp_future = clean_tmp_death_files.submit(
        wait_for=[store_deaths_future]
    )

    # Plant data pipeline (waits for thermal and nuclear clean + table creation)
    plant_sql_future = create_plant_persist_sql_query.submit(
        thermal_clean_future.result(),
        nuclear_clean_future.result(),
        wait_for=[thermal_clean_future, nuclear_clean_future, create_plants_table_future],
    )
    store_plants_future = store_plants_in_postgres.submit(
        plant_sql_future.result(), wait_for=[plant_sql_future]
    )

    # End staging
    staging_end.submit(
        wait_for=[clean_tmp_future, store_plants_future]
    )


if __name__ == "__main__":
    # For scheduling, use:
    # from prefect.deployments import Deployment
    # Deployment.build_from_flow(flow=global_dag, name="government_data_pipeline")
    global_dag()