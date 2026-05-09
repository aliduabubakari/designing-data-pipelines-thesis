from prefect import flow, task
import requests
import subprocess
import json
import csv
import os
import glob
import redis
import psycopg2
from pathlib import Path

# ----------------------------------------------------------------------
# Configuration (minimal safe defaults)
# ----------------------------------------------------------------------
BASE_DIR = Path("dags")
INGEST_DIR = BASE_DIR / "data" / "ingestion"
STAGING_DIR = BASE_DIR / "data" / "staging"
SQL_DIR = BASE_DIR / "sql"
TMP_SQL_DIR = SQL_DIR / "tmp"

# Ensure directories exist
for d in [INGEST_DIR, STAGING_DIR, SQL_DIR, TMP_SQL_DIR]:
    d.mkdir(parents=True, exist_ok=True)

# External system connection defaults
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
PG_CONN_KWARGS = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", 5432)),
    "dbname": os.getenv("PG_DBNAME", "postgres"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "postgres"),
}

# ----------------------------------------------------------------------
# Helper tasks
# ----------------------------------------------------------------------
@task(retries=1, retry_delay_seconds=10)
def run_shell_command(cmd: str) -> str:
    """Execute a shell command and return stdout."""
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Command failed: {cmd}\n{result.stderr}")
    return result.stdout


@task(retries=1, retry_delay_seconds=10)
def download_file(url: str, dest: Path) -> Path:
    """Download a file via HTTP GET."""
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    dest.write_bytes(resp.content)
    return dest


@task(retries=1, retry_delay_seconds=10)
def execute_sql_file(sql_path: Path) -> None:
    """Execute a SQL file against PostgreSQL."""
    conn = psycopg2.connect(**PG_CONN_KWARGS)
    try:
        with conn.cursor() as cur:
            cur.execute(sql_path.read_text())
        conn.commit()
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def redis_client():
    """Return a Redis client (task to allow retries on connection)."""
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


# ----------------------------------------------------------------------
# Ingestion tasks
# ----------------------------------------------------------------------
@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo() -> Path:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    dest = INGEST_DIR / "city_geo_loc.csv"
    return download_file(url, dest)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json() -> Path:
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    dest = INGEST_DIR / "nuclear_plants.json"
    return download_file(url, dest)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: Path) -> Path:
    """Extract nuclear plant CSV data from metadata JSON."""
    data = json.loads(nuclear_json_path.read_text())
    # Assume the JSON contains a 'resources' list with CSV URLs
    resources = data.get("resources", [])
    csv_url = None
    for r in resources:
        if r.get("format", "").lower() == "csv":
            csv_url = r["url"]
            break
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear metadata")
    dest = INGEST_DIR / "nuclear.csv"
    return download_file(csv_url, dest)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> Path:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    dest = INGEST_DIR / "death_resources.json"
    return download_file(url, dest)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resource_list_path: Path, max_resource: int = 5) -> list[Path]:
    """Download death-data files from the resource list."""
    data = json.loads(death_resource_list_path.read_text())
    resources = data.get("resources", [])
    downloaded = []
    for i, r in enumerate(resources):
        if i >= max_resource:
            break
        url = r["url"]
        fname = f"death_{i}.txt"
        dest = INGEST_DIR / fname
        download_file(url, dest)
        downloaded.append(dest)
    return downloaded


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json() -> Path:
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    dest = INGEST_DIR / "thermal_plants.json"
    return download_file(url, dest)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: Path) -> Path:
    """Extract thermal plant CSV data from metadata JSON."""
    data = json.loads(thermal_json_path.read_text())
    resources = data.get("resources", [])
    csv_url = None
    for r in resources:
        if r.get("format", "").lower() == "csv":
            csv_url = r["url"]
            break
    if not csv_url:
        raise ValueError("No CSV resource found in thermal metadata")
    dest = INGEST_DIR / "thermal_plants_.csv"
    return download_file(csv_url, dest)


# ----------------------------------------------------------------------
# Staging tasks
# ----------------------------------------------------------------------
@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv: Path) -> Path:
    """Clean and transform nuclear plant data."""
    dest = STAGING_DIR / "nuclear_clean_datas.csv"
    # Minimal cleaning: copy CSV (real logic would transform)
    dest.write_text(nuclear_csv.read_text())
    return dest


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv: Path) -> Path:
    """Clean and transform thermal plant data."""
    dest = STAGING_DIR / "thermal_plants_clean.csv"
    dest.write_text(thermal_csv.read_text())
    return dest


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> None:
    """Create the power_plants table."""
    sql_file = SQL_DIR / "create_power_plant_table.sql"
    if not sql_file.exists():
        # Provide a minimal default DDL
        sql_file.write_text(
            "CREATE TABLE IF NOT EXISTS power_plants ("
            "id SERIAL PRIMARY KEY, "
            "name TEXT, "
            "type TEXT, "
            "capacity_mw NUMERIC"
            ");"
        )
    execute_sql_file(sql_file)


@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> None:
    """Create the deaths table."""
    sql_file = SQL_DIR / "create_death_table.sql"
    if not sql_file.exists():
        sql_file.write_text(
            "CREATE TABLE IF NOT EXISTS deaths ("
            "id SERIAL PRIMARY KEY, "
            "name TEXT, "
            "date_of_death DATE"
            ");"
        )
    execute_sql_file(sql_file)


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: list[Path]) -> None:
    """Load death-data files and track imports in Redis."""
    r = redis_client()
    raw_key = "death_raw"
    imported_key = "imported_death_files"
    # Store file contents in Redis
    for f in death_files:
        content = f.read_text()
        r.lpush(raw_key, content)
    # Track imported file names
    r.set(imported_key, json.dumps([str(f) for f in death_files]))


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: Path) -> Path:
    """Process raw death data and generate SQL insertion statements."""
    r = redis_client()
    raw_key = "death_raw"
    sql_path = TMP_SQL_DIR / "death_insert.sql"
    # Read all raw death data from Redis
    raw_entries = r.lrange(raw_key, 0, -1)
    # Minimal transformation: write INSERT statements
    lines = []
    for entry in raw_entries:
        # Assume entry is a simple name,date line
        parts = entry.strip().split(",")
        if len(parts) >= 2:
            name, date = parts[0], parts[1]
            lines.append(f"INSERT INTO deaths (name, date_of_death) VALUES ('{name}', '{date}');")
    sql_path.write_text("\n".join(lines))
    return sql_path


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(death_sql: Path) -> bool:
    """Decide whether death-data persistence should proceed."""
    content = death_sql.read_text().strip()
    return bool(content)  # True if there are SQL statements


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(death_sql: Path) -> None:
    """Insert death data into PostgreSQL."""
    execute_sql_file(death_sql)


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(death_sql: Path) -> None:
    """Clean temporary death-data artifacts."""
    r = redis_client()
    r.delete("death_raw")
    if death_sql.exists():
        death_sql.unlink()


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(
    thermal_clean: Path, nuclear_clean: Path
) -> Path:
    """Generate SQL insertion statements for plant data."""
    sql_path = TMP_SQL_DIR / "plant_insert.sql"
    lines = []
    # Process thermal
    if thermal_clean.exists():
        reader = csv.DictReader(thermal_clean.read_text().splitlines())
        for row in reader:
            lines.append(
                f"INSERT INTO power_plants (name, type, capacity_mw) "
                f"VALUES ('{row.get('name','')}', 'thermal', {row.get('capacity_mw',0)});"
            )
    # Process nuclear
    if nuclear_clean.exists():
        reader = csv.DictReader(nuclear_clean.read_text().splitlines())
        for row in reader:
            lines.append(
                f"INSERT INTO power_plants (name, type, capacity_mw) "
                f"VALUES ('{row.get('name','')}', 'nuclear', {row.get('capacity_mw',0)});"
            )
    sql_path.write_text("\n".join(lines))
    return sql_path


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(plant_sql: Path) -> None:
    """Insert plant data into PostgreSQL."""
    execute_sql_file(plant_sql)


# ----------------------------------------------------------------------
# Sub-flows (orchestration groups)
# ----------------------------------------------------------------------
@flow(name="ingestion_pipeline")
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    # Start all parallel downloads
    city_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_list_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()

    # Dependent tasks
    nuclear_data_future = get_nuclear_data.submit(nuclear_json_future)
    death_resources_future = get_death_resources.submit(death_list_future)
    thermal_data_future = get_thermal_data.submit(thermal_json_future)

    # Gather all results to ensure completion
    city_future.result()
    nuclear_data_future.result()
    death_resources_future.result()
    thermal_data_future.result()


@flow(name="staging_pipeline")
def staging_pipeline():
    """Execute the staging-stage subgraph for transformation and persistence."""
    # Start parallel tasks
    nuclear_clean_future = import_nuclear_clean_data.submit(
        INGEST_DIR / "nuclear.csv"
    )
    thermal_clean_future = import_thermal_clean_data.submit(
        INGEST_DIR / "thermal_plants_.csv"
    )
    create_pp_table_future = create_power_plants_table.submit()
    create_death_table_future = create_death_table.submit()

    # Death branch
    death_files = glob.glob(str(INGEST_DIR / "death_*.txt"))
    death_paths = [Path(f) for f in death_files]
    load_future = load_data_from_ingestion.submit(
        death_paths, wait_for=[create_death_table_future]
    )
    cleanse_future = cleanse_death_data.submit(
        INGEST_DIR / "city_geo_loc.csv", wait_for=[load_future]
    )
    emptiness_future = death_emptiness_check.submit(
        cleanse_future, wait_for=[cleanse_future]
    )

    # Conditional branch: store deaths only if not empty
    emptiness_result = emptiness_future.result()
    if emptiness_result:
        store_future = store_deaths_in_postgres.submit(
            cleanse_future, wait_for=[emptiness_future]
        )
        clean_future = clean_tmp_death_files.submit(
            cleanse_future, wait_for=[store_future]
        )
    else:
        clean_future = clean_tmp_death_files.submit(
            cleanse_future, wait_for=[emptiness_future]
        )

    # Plant branch (sequential chain)
    plant_sql_future = create_plant_persist_sql_query.submit(
        thermal_clean_future,
        nuclear_clean_future,
        wait_for=[thermal_clean_future, nuclear_clean_future, create_pp_table_future],
    )
    store_plants_future = store_plants_in_postgres.submit(
        plant_sql_future, wait_for=[plant_sql_future]
    )

    # Wait for all terminal tasks
    clean_future.result()
    store_plants_future.result()


# ----------------------------------------------------------------------
# Top-level flow
# ----------------------------------------------------------------------
@flow(name="global_dag")
def global_dag():
    """Process French government death-record and power-plant data."""
    # Start
    ingestion_pipeline()
    # Staging depends on ingestion
    staging_pipeline()
    # End


# ----------------------------------------------------------------------
# Local execution
# ----------------------------------------------------------------------
if __name__ == "__main__":
    global_dag()
    # To schedule this flow, create a deployment:
    #   prefect deployment build global_dag.py:global_dag -n "global_dag_deployment"
    #   prefect deployment apply global_dag-deployment.yaml
    # Then set a schedule in the deployment YAML or via Prefect Cloud/Server UI.