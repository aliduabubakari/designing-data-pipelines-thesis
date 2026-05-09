from dagster import op, job, In, Out, Nothing, DynamicOut, DynamicOutput, graph
import os
import json
import csv
import subprocess
import requests
import redis
import psycopg2
from pathlib import Path
import glob

# --- Configuration stubs ---
POSTGRES_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "postgres",
    "user": "postgres",
    "password": "postgres",
}

REDIS_CONFIG = {
    "host": "localhost",
    "port": 6379,
    "db": 0,
}

BASE_DATA_DIR = Path("dags/data")
INGESTION_DIR = BASE_DATA_DIR / "ingestion"
STAGING_DIR = BASE_DATA_DIR / "staging"
SQL_DIR = Path("dags/sql")
TMP_SQL_DIR = SQL_DIR / "tmp"

# Ensure directories exist
for d in [INGESTION_DIR, STAGING_DIR, TMP_SQL_DIR]:
    d.mkdir(parents=True, exist_ok=True)


# --- Helper functions ---
def get_redis_client():
    return redis.Redis(host=REDIS_CONFIG["host"], port=REDIS_CONFIG["port"], db=REDIS_CONFIG["db"])


def get_pg_connection():
    return psycopg2.connect(**POSTGRES_CONFIG)


# ==============================================================================
# INGESTION PIPELINE OPS
# ==============================================================================

@op
def ingestion_start() -> str:
    """Start the ingestion stage."""
    return "ingestion_started"


@op
def get_city_code_geo(ingestion_start_token: str) -> str:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    subprocess.run(["wget", "-O", str(output_path), url], check=True)
    return str(output_path)


@op
def get_nuclear_json(ingestion_start_token: str) -> str:
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = INGESTION_DIR / "nuclear_plants.json"
    subprocess.run(["wget", "-O", str(output_path), url], check=True)
    return str(output_path)


@op
def get_nuclear_data(nuclear_json_path: str) -> str:
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, "r") as f:
        metadata = json.load(f)

    # Extract the first CSV resource URL from the dataset metadata
    resources = metadata.get("resources", [])
    csv_url = None
    for res in resources:
        if res.get("format", "").lower() == "csv":
            csv_url = res["url"]
            break

    if not csv_url:
        raise ValueError("No CSV resource found in nuclear metadata")

    output_path = INGESTION_DIR / "nuclear.csv"
    subprocess.run(["wget", "-O", str(output_path), csv_url], check=True)
    return str(output_path)


@op
def get_death_resource_list(ingestion_start_token: str) -> str:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = INGESTION_DIR / "death_resources.json"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, "w") as f:
        json.dump(response.json(), f)
    return str(output_path)


@op
def get_death_resources(death_resource_list_path: str) -> str:
    """Download death-data files from the resource list."""
    max_resource = 5
    with open(death_resource_list_path, "r") as f:
        metadata = json.load(f)

    resources = metadata.get("resources", [])
    downloaded = []
    for i, res in enumerate(resources):
        if i >= max_resource:
            break
        file_url = res["url"]
        filename = f"death_{i}.txt"
        output_path = INGESTION_DIR / filename
        subprocess.run(["wget", "-O", str(output_path), file_url], check=True)
        downloaded.append(str(output_path))

    return ",".join(downloaded)


@op
def get_thermal_json(ingestion_start_token: str) -> str:
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = INGESTION_DIR / "thermal_plants.json"
    subprocess.run(["wget", "-O", str(output_path), url], check=True)
    return str(output_path)


@op
def get_thermal_data(thermal_json_path: str) -> str:
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, "r") as f:
        metadata = json.load(f)

    resources = metadata.get("resources", [])
    csv_url = None
    for res in resources:
        if res.get("format", "").lower() == "csv":
            csv_url = res["url"]
            break

    if not csv_url:
        raise ValueError("No CSV resource found in thermal metadata")

    output_path = INGESTION_DIR / "thermal_plants_.csv"
    subprocess.run(["wget", "-O", str(output_path), csv_url], check=True)
    return str(output_path)


@op
def ingestion_end(
    city_geo: str,
    nuclear_data: str,
    death_resources: str,
    thermal_data: str,
) -> str:
    """End the ingestion stage."""
    return "ingestion_complete"


# ==============================================================================
# STAGING PIPELINE OPS
# ==============================================================================

@op
def staging_start(ingestion_complete_token: str) -> str:
    """Start the staging stage."""
    return "staging_started"


@op
def import_nuclear_clean_data(staging_start_token: str) -> str:
    """Clean and transform nuclear plant data."""
    input_path = INGESTION_DIR / "nuclear.csv"
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"

    # Minimal cleaning: read CSV, apply basic transformations, write clean version
    with open(input_path, "r") as infile, open(output_path, "w", newline="") as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        header = next(reader)
        writer.writerow(header)
        for row in reader:
            # Basic cleaning: strip whitespace
            cleaned_row = [cell.strip() for cell in row]
            writer.writerow(cleaned_row)

    return str(output_path)


@op
def import_thermal_clean_data(nuclear_clean_path: str) -> str:
    """Clean and transform thermal plant data."""
    input_path = INGESTION_DIR / "thermal_plants_.csv"
    output_path = STAGING_DIR / "thermal_plants_clean.csv"

    with open(input_path, "r") as infile, open(output_path, "w", newline="") as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        header = next(reader)
        writer.writerow(header)
        for row in reader:
            cleaned_row = [cell.strip() for cell in row]
            writer.writerow(cleaned_row)

    return str(output_path)


@op
def create_power_plants_table(thermal_clean_path: str) -> str:
    """Create the power plants table."""
    sql_file = SQL_DIR / "create_power_plant_table.sql"
    if not sql_file.exists():
        # Create a default SQL file if it doesn't exist
        sql_file.parent.mkdir(parents=True, exist_ok=True)
        with open(sql_file, "w") as f:
            f.write("""
                CREATE TABLE IF NOT EXISTS power_plants (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255),
                    type VARCHAR(50),
                    capacity_mw FLOAT,
                    location VARCHAR(255),
                    status VARCHAR(50)
                );
            """)

    with open(sql_file, "r") as f:
        sql = f.read()

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    finally:
        conn.close()

    return "power_plants_table_created"


@op
def create_death_table(staging_start_token: str) -> str:
    """Create the deaths table."""
    sql_file = SQL_DIR / "create_death_table.sql"
    if not sql_file.exists():
        sql_file.parent.mkdir(parents=True, exist_ok=True)
        with open(sql_file, "w") as f:
            f.write("""
                CREATE TABLE IF NOT EXISTS deaths (
                    id SERIAL PRIMARY KEY,
                    first_name VARCHAR(255),
                    last_name VARCHAR(255),
                    birth_date DATE,
                    death_date DATE,
                    city_code VARCHAR(10),
                    city_name VARCHAR(255)
                );
            """)

    with open(sql_file, "r") as f:
        sql = f.read()

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    finally:
        conn.close()

    return "deaths_table_created"


@op
def load_data_from_ingestion(death_table_created: str) -> str:
    """Load death-data files and track imports in Redis."""
    r = get_redis_client()
    death_files = glob.glob(str(INGESTION_DIR / "death_*.txt"))

    all_data = []
    imported_files = set()

    # Get previously imported files
    prev_imported = r.smembers("imported_death_files")
    prev_imported = {f.decode() for f in prev_imported}

    for filepath in death_files:
        filename = os.path.basename(filepath)
        if filename in prev_imported:
            continue
        with open(filepath, "r") as f:
            all_data.append(f.read())
        imported_files.add(filename)

    # Store raw data in Redis
    r.set("death_raw", "\n".join(all_data))

    # Update imported files set
    if imported_files:
        r.sadd("imported_death_files", *imported_files)

    return "death_data_loaded_to_redis"


@op
def cleanse_death_data(load_status: str) -> str:
    """Process raw death data and generate SQL insertion statements."""
    r = get_redis_client()
    raw_data = r.get("death_raw")
    if not raw_data:
        return "no_death_data"

    raw_data = raw_data.decode()
    city_geo_path = INGESTION_DIR / "city_geo_loc.csv"

    # Load city geo lookup
    city_lookup = {}
    if city_geo_path.exists():
        with open(city_geo_path, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                code = row.get("code_postal", "").strip()
                city = row.get("nom_commune", "").strip()
                if code:
                    city_lookup[code] = city

    # Generate SQL insert statements
    sql_statements = []
    lines = raw_data.strip().split("\n")
    for line in lines:
        parts = line.split(",")
        if len(parts) >= 5:
            first_name = parts[0].strip().replace("'", "''")
            last_name = parts[1].strip().replace("'", "''")
            birth_date = parts[2].strip()
            death_date = parts[3].strip()
            city_code = parts[4].strip()
            city_name = city_lookup.get(city_code, "Unknown")

            sql = f"INSERT INTO deaths (first_name, last_name, birth_date, death_date, city_code, city_name) VALUES ('{first_name}', '{last_name}', '{birth_date}', '{death_date}', '{city_code}', '{city_name}');"
            sql_statements.append(sql)

    output_path = TMP_SQL_DIR / "death_insert.sql"
    with open(output_path, "w") as f:
        f.write("\n".join(sql_statements))

    return str(output_path)


@op
def death_emptiness_check(death_sql_path: str) -> dict:
    """Decide whether death-data persistence should proceed."""
    with open(death_sql_path, "r") as f:
        content = f.read().strip()

    is_empty = len(content) == 0
    return {
        "sql_path": death_sql_path,
        "is_empty": is_empty,
        "proceed": not is_empty,
    }


@op
def store_deaths_in_postgres(decision: dict) -> str:
    """Insert death data into PostgreSQL."""
    if not decision.get("proceed"):
        return "skipped_empty_death_data"

    sql_path = decision["sql_path"]
    with open(sql_path, "r") as f:
        sql = f.read()

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    finally:
        conn.close()

    return "deaths_stored"


@op
def clean_tmp_death_files(store_status: str) -> str:
    """Clean temporary death-data artifacts."""
    r = get_redis_client()
    r.delete("death_raw")

    sql_path = TMP_SQL_DIR / "death_insert.sql"
    if sql_path.exists():
        sql_path.unlink()

    return "tmp_death_files_cleaned"


@op
def create_plant_persist_sql_query(power_plants_table_created: str) -> str:
    """Generate SQL insertion statements for plant data."""
    thermal_path = STAGING_DIR / "thermal_plants_clean.csv"
    nuclear_path = STAGING_DIR / "nuclear_clean_datas.csv"

    sql_statements = []

    for filepath in [thermal_path, nuclear_path]:
        if not filepath.exists():
            continue

        with open(filepath, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get("name", row.get("nom", "")).strip().replace("'", "''")
                plant_type = row.get("type", row.get("filiere", "unknown")).strip()
                capacity = row.get("capacity_mw", row.get("puissance", "0")).strip()
                location = row.get("location", row.get("commune", "")).strip().replace("'", "''")
                status = row.get("status", row.get("etat", "active")).strip()

                sql = f"INSERT INTO power_plants (name, type, capacity_mw, location, status) VALUES ('{name}', '{plant_type}', {capacity}, '{location}', '{status}');"
                sql_statements.append(sql)

    output_path = TMP_SQL_DIR / "plant_insert.sql"
    with open(output_path, "w") as f:
        f.write("\n".join(sql_statements))

    return str(output_path)


@op
def store_plants_in_postgres(plant_sql_path: str) -> str:
    """Insert plant data into PostgreSQL."""
    with open(plant_sql_path, "r") as f:
        sql = f.read()

    if not sql.strip():
        return "no_plant_data"

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    finally:
        conn.close()

    return "plants_stored"


@op
def staging_end(
    clean_tmp_status: str,
    plants_stored_status: str,
) -> str:
    """End the staging stage."""
    return "staging_complete"


# ==============================================================================
# TOP-LEVEL OPS
# ==============================================================================

@op
def start_global() -> str:
    """Start the top-level pipeline."""
    return "global_started"


@op
def end_global(staging_complete_token: str) -> str:
    """Mark completion of the top-level pipeline."""
    return "global_complete"


# ==============================================================================
# SUB-GRAPHS (ingestion_pipeline, staging_pipeline)
# ==============================================================================

@graph
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    start = ingestion_start()

    city_geo = get_city_code_geo(start)
    nuclear_json = get_nuclear_json(start)
    death_resource_list = get_death_resource_list(start)
    thermal_json = get_thermal_json(start)

    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_resource_list)
    thermal_data = get_thermal_data(thermal_json)

    end = ingestion_end(city_geo, nuclear_data, death_resources, thermal_data)
    return end


@graph
def staging_pipeline():
    """Execute the staging-stage subgraph for transformation and persistence."""
    start = staging_start()

    # Parallel branches
    nuclear_clean = import_nuclear_clean_data(start)
    thermal_clean = import_thermal_clean_data(nuclear_clean)
    power_plants_table = create_power_plants_table(thermal_clean)
    death_table = create_death_table(start)

    # Death data branch
    load_status = load_data_from_ingestion(death_table)
    death_sql = cleanse_death_data(load_status)
    decision = death_emptiness_check(death_sql)

    # Conditional branch: store deaths if not empty
    store_status = store_deaths_in_postgres(decision)
    clean_status = clean_tmp_death_files(store_status)

    # Plant data branch
    plant_sql = create_plant_persist_sql_query(power_plants_table)
    plants_stored = store_plants_in_postgres(plant_sql)

    end = staging_end(clean_status, plants_stored)
    return end


# ==============================================================================
# TOP-LEVEL JOB
# ==============================================================================

@job
def global_dag():
    """Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading."""
    start = start_global()
    ingestion_result = ingestion_pipeline()
    staging_result = staging_pipeline()
    end_global(staging_result)


# ==============================================================================
# LOCAL EXECUTION
# ==============================================================================

if __name__ == "__main__":
    global_dag.execute_in_process()