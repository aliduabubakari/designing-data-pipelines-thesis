"""
Government Data Integration Pipeline
Pipeline ID: M4TTRX__data-eng-project__global_dag.py
Name: global_dag
Purpose: Process French government death-record and power-plant data through
         ingestion, cleansing, SQL generation, and PostgreSQL loading.
Execution model: batch
Topology pattern: staged_etl
"""

import csv
import json
import os
import subprocess
from pathlib import Path
from typing import List

import psycopg2
import redis
import requests
from prefect import flow, get_run_logger, task

# =============================================================================
# Configuration
# =============================================================================

DATA_GOUV_API_BASE = "https://www.data.gouv.fr/api/1/datasets/"
DAGS_DATA_DIR = Path("dags/data")
DAGS_SQL_DIR = Path("dags/sql")
INGESTION_DIR = DAGS_DATA_DIR / "ingestion"
STAGING_DIR = DAGS_DATA_DIR / "staging"
SQL_TMP_DIR = DAGS_SQL_DIR / "tmp"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "postgres")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))


def get_postgres_connection():
    """Get PostgreSQL database connection."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        database=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def get_redis_client():
    """Get Redis client."""
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


# =============================================================================
# Ingestion Pipeline Tasks
# =============================================================================

@task(retries=1, retry_delay_seconds=10)
def start_ingestion() -> str:
    """Start the ingestion stage."""
    logger = get_run_logger()
    logger.info("Starting ingestion pipeline")
    return "ingestion_started"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo() -> Path:
    """Download city geographic location data via shell command."""
    logger = get_run_logger()
    url = (
        "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/"
        "20200309-131459/communes-departement-region.csv"
    )
    output_path = INGESTION_DIR / "city_geo_loc.csv"

    INGESTION_DIR.mkdir(parents=True, exist_ok=True)

    logger.info(f"Downloading city geo data from {url}")
    result = subprocess.run(
        ["curl", "-s", "-L", "-o", str(output_path), url],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Failed to download city geo data: {result.stderr}")

    logger.info(f"City geo data saved to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json() -> Path:
    """Download nuclear plant metadata via shell command."""
    logger = get_run_logger()
    url = f"{DATA_GOUV_API_BASE}63587afc1e8e90e9ce487174/"
    output_path = INGESTION_DIR / "nuclear_plants.json"

    INGESTION_DIR.mkdir(parents=True, exist_ok=True)

    logger.info(f"Downloading nuclear metadata from {url}")
    result = subprocess.run(
        ["curl", "-s", "-L", "-o", str(output_path), url],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Failed to download nuclear metadata: {result.stderr}")

    logger.info(f"Nuclear metadata saved to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: Path) -> Path:
    """Extract nuclear plant CSV data from metadata."""
    logger = get_run_logger()
    output_path = INGESTION_DIR / "nuclear.csv"

    logger.info(f"Extracting nuclear data from {nuclear_json_path}")

    with open(nuclear_json_path, "r", encoding="utf-8") as f:
        metadata = json.load(f)

    csv_url = None
    for resource in metadata.get("resources", []):
        fmt = resource.get("format", "").lower()
        if fmt == "csv":
            csv_url = resource.get("url") or resource.get("download_url")
            break

    if csv_url:
        result = subprocess.run(
            ["curl", "-s", "-L", "-o", str(output_path), csv_url],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            raise RuntimeError(f"Failed to download nuclear CSV: {result.stderr}")
    else:
        output_path.touch()
        logger.warning("No nuclear CSV resource found, creating empty file")

    logger.info(f"Nuclear data saved to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> Path:
    """Fetch the list of death-data resources via HTTP request."""
    logger = get_run_logger()
    url = f"{DATA_GOUV_API_BASE}5de8f397634f4164071119c5"
    output_path = INGESTION_DIR / "death_resources.json"

    INGESTION_DIR.mkdir(parents=True, exist_ok=True)

    logger.info(f"Fetching death resource list from {url}")
    response = requests.get(url, timeout=30)
    response.raise_for_status()

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(response.json(), f)

    logger.info(f"Death resource list saved to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(resources_path: Path, max_resource: int = 5) -> List[Path]:
    """Download death-data files from the resource list."""
    logger = get_run_logger()

    with open(resources_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    resources = data.get("resources", [])[:max_resource]
    downloaded_files = []

    for i, resource in enumerate(resources):
        url = resource.get("url") or resource.get("download_url")
        if not url:
            continue

        filename = f"death_{i}.txt"
        output_path = INGESTION_DIR / filename

        logger.info(f"Downloading death resource {i} from {url}")
        result = subprocess.run(
            ["curl", "-s", "-L", "-o", str(output_path), url],
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            downloaded_files.append(output_path)
        else:
            logger.warning(f"Failed to download death resource {i}: {result.stderr}")

    logger.info(f"Downloaded {len(downloaded_files)} death resource files")
    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json() -> Path:
    """Download thermal plant metadata via shell command."""
    logger = get_run_logger()
    url = f"{DATA_GOUV_API_BASE}63587afb1cc488641390f68e/"
    output_path = INGESTION_DIR / "thermal_plants.json"

    INGESTION_DIR.mkdir(parents=True, exist_ok=True)

    logger.info(f"Downloading thermal metadata from {url}")
    result = subprocess.run(
        ["curl", "-s", "-L", "-o", str(output_path), url],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Failed to download thermal metadata: {result.stderr}")

    logger.info(f"Thermal metadata saved to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: Path) -> Path:
    """Extract thermal plant CSV data from metadata."""
    logger = get_run_logger()
    output_path = INGESTION_DIR / "thermal_plants_.csv"

    logger.info(f"Extracting thermal data from {thermal_json_path}")

    with open(thermal_json_path, "r", encoding="utf-8") as f:
        metadata = json.load(f)

    csv_url = None
    for resource in metadata.get("resources", []):
        fmt = resource.get("format", "").lower()
        if fmt == "csv":
            csv_url = resource.get("url") or resource.get("download_url")
            break

    if csv_url:
        result = subprocess.run(
            ["curl", "-s", "-L", "-o", str(output_path), csv_url],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            raise RuntimeError(f"Failed to download thermal CSV: {result.stderr}")
    else:
        output_path.touch()
        logger.warning("No thermal CSV resource found, creating empty file")

    logger.info(f"Thermal data saved to {output_path}")
    return output_path


@task
def end_ingestion() -> str:
    """End the ingestion stage."""
    logger = get_run_logger()
    logger.info("Ingestion pipeline completed")
    return "ingestion_completed"


# =============================================================================
# Staging Pipeline Tasks
# =============================================================================

@task
def start_staging() -> str:
    """Start the staging stage."""
    logger = get_run_logger()
    logger.info("Starting staging pipeline")
    return "staging_started"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_path: Path) -> Path:
    """Clean and transform nuclear plant data."""
    logger = get_run_logger()
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"

    STAGING_DIR.mkdir(parents=True, exist_ok=True)

    logger.info(f"Cleaning nuclear data from {nuclear_csv_path}")

    rows = []
    if nuclear_csv_path.exists() and nuclear_csv_path.stat().st_size > 0:
        with open(nuclear_csv_path, "r", newline="", encoding="utf-8") as infile:
            reader = csv.DictReader(infile, delimiter=";")
            rows = list(reader)

    if rows:
        fieldnames = list(rows[0].keys())
        with open(output_path, "w", newline="", encoding="utf-8") as outfile:
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
    else:
        with open(output_path, "w", newline="", encoding="utf-8") as outfile:
            pass

    logger.info(f"Clean nuclear data saved to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_path: Path) -> Path:
    """Clean and transform thermal plant data."""
    logger = get_run_logger()
    output_path = STAGING_DIR / "thermal_plants_clean.csv"

    STAGING_DIR.mkdir(parents=True, exist_ok=True)

    logger.info(f"Cleaning thermal data from {thermal_csv_path}")

    rows = []
    if thermal_csv_path.exists() and thermal_csv_path.stat().st_size > 0:
        with open(thermal_csv_path, "r", newline="", encoding="utf-8") as infile:
            reader = csv.DictReader(infile, delimiter=";")
            rows = list(reader)

    if rows:
        fieldnames = list(rows[0].keys())
        with open(output_path, "w", newline="", encoding="utf-8") as outfile:
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
    else:
        with open(output_path, "w", newline="", encoding="utf-8") as outfile:
            pass

    logger.info(f"Clean thermal data saved to {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> str:
    """Create the power plants table via SQL query."""
    logger = get_run_logger()

    sql_path = DAGS_SQL_DIR / "create_power_plant_table.sql"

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

    if sql_path.exists():
        with open(sql_path, "r", encoding="utf-8") as f:
            create_sql = f.read()

    conn = get_postgres_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(create_sql)
        conn.commit()
        logger.info("Power plants table created successfully")
        return "power_plants_table_created"
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> str:
    """Create the deaths table via SQL query."""
    logger = get_run_logger()

    sql_path = DAGS_SQL_DIR / "create_death_table.sql"

    create_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        date_of_death DATE,
        location VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """

    if sql_path.exists():
        with open(sql_path, "r", encoding="utf-8") as f:
            create_sql = f.read()

    conn = get_postgres_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(create_sql)
        conn.commit()
        logger.info("Deaths table created successfully")
        return "deaths_table_created"
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[Path]) -> str:
    """Load death-data files and track imports in Redis."""
    logger = get_run_logger()

    redis_client = get_redis_client()

    death_data = []
    for death_file in death_files:
        if death_file.exists():
            with open(death_file, "r", encoding="utf-8") as f:
                content = f.read()
                death_data.append(content)

    redis_client.set("death_raw", json.dumps(death_data))

    imported_files = [str(f) for f in death_files]
    redis_client.set("imported_death_files", json.dumps(imported_files))

    logger.info(f"Loaded {len(death_files)} death files into Redis")
    return "death_data_loaded"


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: Path) -> Path:
    """Process raw death data and generate SQL insertion statements."""
    logger = get_run_logger()

    SQL_TMP_DIR.mkdir(parents=True, exist_ok=True)
    output_path = SQL_TMP_DIR / "death_insert.sql"

    redis_client = get_redis_client()

    death_data_json = redis_client.get("death_raw")
    if not death_data_json:
        logger.warning("No death data found in Redis")
        with open(output_path, "w", encoding="utf-8") as f:
            f.write("-- No death data to insert\n")
        return output_path

    death_data = json.loads(death_data_json)

    city_geo = {}
    if city_geo_path.exists():
        with open(city_geo_path, "r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f, delimiter=",")
            for row in reader:
                city_geo[row.get("code", "")] = row

    sql_statements = []
    for data in death_data:
        lines = data.strip().split("\n") if isinstance(data, str) else []
        for line in lines:
            if line.strip():
                safe_line = line.replace("'", "''")[:100]
                sql_statements.append(
                    f"INSERT INTO deaths (name, date_of_death, location) "
                    f"VALUES ('{safe_line}', CURRENT_DATE, 'Unknown');"
                )

    with open(output_path, "w", encoding="utf-8") as f:
        content = "\n".join(sql_statements) if sql_statements else "-- No death data to insert\n"
        f.write(content)

    logger.info(f"Generated death SQL at {output_path}")
    return output_path


@task
def death_emptiness_check(death_sql_path: Path) -> bool:
    """Decide whether death-data persistence should proceed."""
    logger = get_run_logger()

    if not death_sql_path.exists():
        logger.info("Death SQL file does not exist, skipping persistence")
        return False

    with open(death_sql_path, "r", encoding="utf-8") as f:
        content = f.read().strip()

    has_data = "INSERT INTO" in content and len(content) > 50

    logger.info(f"Death emptiness check: {'has data' if has_data else 'empty'}")
    return has_data


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(death_sql_path: Path) -> str:
    """Insert death data into PostgreSQL via SQL query."""
    logger = get_run_logger()

    if not death_sql_path.exists():
        logger.warning("Death SQL file not found")
        return "no_deaths_inserted"

    with open(death_sql_path, "r", encoding="utf-8") as f:
        sql_content = f.read()

    conn = get_postgres_connection()
    try:
        cursor = conn.cursor()
        for statement in sql_content.split(";"):
            statement = statement.strip()
            if statement and not statement.startswith("--"):
                try:
                    cursor.execute(statement)
                except Exception as e:
                    logger.warning(f"Error executing statement: {e}")
        conn.commit()
        logger.info("Death data inserted into PostgreSQL")
        return "deaths_inserted"
    finally:
        conn.close()


@task
def clean_tmp_death_files(death_sql_path: Path) -> str:
    """Clean temporary death-data artifacts."""
    logger = get_run_logger()

    redis_client = get_redis_client()

    redis_client.delete("death_raw")
    redis_client.delete("imported_death_files")

    if death_sql_path.exists():
        death_sql_path.unlink()

    logger.info("Cleaned temporary death files")
    return "death_temp_files_cleaned"


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(
    nuclear_clean_path: Path, thermal_clean_path: Path
) -> Path:
    """Generate SQL insertion statements for plant data."""
    logger = get_run_logger()

    SQL_TMP_DIR.mkdir(parents=True, exist_ok=True)
    output_path = SQL_TMP_DIR / "plant_insert.sql"

    sql_statements = []

    if nuclear_clean_path.exists():
        with open(nuclear_clean_path, "r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get("name", row.get("nom", "Unknown")).replace("'", "''")
                capacity = row.get("capacity", row.get("puissance", 0))
                location = row.get("location", row.get("commune", "Unknown")).replace("'", "''")
                sql_statements.append(
                    f"INSERT INTO power_plants (name, type, capacity_mw, location) "
                    f"VALUES ('{name}', 'nuclear', {capacity}, '{location}');"
                )

    if thermal_clean_path.exists():
        with open(thermal_clean_path, "r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get("name", row.get("nom", "Unknown")).replace("'", "''")
                capacity = row.get("capacity", row.get("puissance", 0))
                location = row.get("location", row.get("commune", "Unknown")).replace("'", "''")
                sql_statements.append(
                    f"INSERT INTO power_plants (name, type, capacity_mw, location) "
                    f"VALUES ('{name}', 'thermal', {capacity}, '{location}');"
                )

    with open(output_path, "w", encoding="utf-8") as f:
        content = "\n".join(sql_statements) if sql_statements else "-- No plant data to insert\n"
        f.write(content)

    logger.info(f"Generated plant SQL at {output_path}")
    return output_path


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(plant_sql_path: Path) -> str:
    """Insert plant data into PostgreSQL via SQL query."""
    logger = get_run_logger()

    if not plant_sql_path.exists():
        logger.warning("Plant SQL file not found")
        return "no_plants_inserted"

    with open(plant_sql_path, "r", encoding="utf-8") as f:
        sql_content = f.read()

    conn = get_postgres_connection()
    try:
        cursor = conn.cursor()
        for statement in sql_content.split(";"):
            statement = statement.strip()
            if statement and not statement.startswith("--"):
                try:
                    cursor.execute(statement)
                except Exception as e:
                    logger.warning(f"Error executing statement: {e}")
        conn.commit()
        logger.info("Plant data inserted into PostgreSQL")
        return "plants_inserted"
    finally:
        conn.close()


@task
def end_staging() -> str:
    """End the staging stage."""
    logger = get_run_logger()
    logger.info("Staging pipeline completed")
    return "staging_completed"


# =============================================================================
# Sub-flow Definitions
# =============================================================================

@flow(name="ingestion_pipeline")
def ingestion_pipeline() -> dict:
    """Execute the ingestion-stage subgraph."""
    logger = get_run_logger()
    logger.info("Starting ingestion pipeline flow")

    start_result = start_ingestion.submit()

    city_geo_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_resources_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()

    city_geo_path = city_geo_future.result()
    nuclear_json_path = nuclear_json_future.result()
    death_resources_path = death_resources_future.result()
    thermal_json_path = thermal_json_future.result()

    nuclear_data_future = get_nuclear_data.submit(nuclear_json_path)
    death_files_future = get_death_resources.submit(death_resources_path)
    thermal_data_future = get_thermal_data.submit(thermal_json_path)

    nuclear_csv_path = nuclear_data_future.result()
    death_files = death_files_future.result()
    thermal_csv_path = thermal_data_future.result()

    end_ingestion.submit().wait()

    return {
        "status": "ingestion_completed",
        "nuclear_csv": nuclear_csv_path,
        "thermal_csv": thermal_csv_path,
        "death_files": death_files,
        "city_geo": city_geo_path,
    }


@flow(name="staging_pipeline")
def staging_pipeline(ingestion_outputs: dict) -> str:
    """Execute the staging-stage subgraph for transformation and persistence."""
    logger = get_run_logger()
    logger.info("Starting staging pipeline flow")

    start_staging.submit().wait()

    nuclear_clean_future = import_nuclear_clean_data.submit(
        ingestion_outputs["nuclear_csv"]
    )
    thermal_clean_future = import_thermal_clean_data.submit(
        ingestion_outputs["thermal_csv"]
    )
    death_table_future = create_death_table.submit()

    nuclear_clean_path = nuclear_clean_future.result()
    thermal_clean_path = thermal_clean_future.result()
    death_table_future.result()

    power_plants_table_future = create_power_plants_table.submit()
    power_plants_table_future.result()

    load_data_from_ingestion.submit(ingestion_outputs["death_files"]).wait()

    death_sql_path = cleanse_death_data.submit(ingestion_outputs["city_geo"]).result()

    has_death_data = death_emptiness_check.submit(death_sql_path).result()

    if has_death_data:
        store_deaths_in_postgres.submit(death_sql_path).wait()
        clean_tmp_death_files.submit(death_sql_path).wait()

    plant_sql_path = create_plant_persist_sql_query.submit(
        nuclear_clean_path, thermal_clean_path
    ).result()
    store_plants_in_postgres.submit(plant_sql_path).wait()

    return end_staging.submit().result()


# =============================================================================
# Main Flow
# =============================================================================

@flow(name="global_dag")
def global_dag():
    """
    Government Data Integration Pipeline.

    Process French government death-record and power-plant data through
    ingestion, cleansing, SQL generation, and PostgreSQL loading.

    Schedule: Manual execution (no automatic scheduling configured).
    For deployment scheduling, use:
        prefect deployment build global_dag:global_dag --name "government-data-pipeline"
        prefect deployment apply global_dag-deployment.yaml
    """
    logger = get_run_logger()
    logger.info("Starting global_dag pipeline - start_global")

    ingestion_outputs = ingestion_pipeline()

    staging_result = staging_pipeline(ingestion_outputs)

    logger.info("Pipeline completed - end_global")

    return {
        "status": "completed",
        "ingestion": ingestion_outputs,
        "staging": staging_result,
    }


if __name__ == "__main__":
    global_dag()