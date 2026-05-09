import os
import json
import csv
import subprocess
import requests
import redis
import psycopg2
from pathlib import Path
from typing import List, Dict, Any, Optional
from prefect import flow, task


# Configuration
BASE_DIR = Path("dags")
DATA_DIR = BASE_DIR / "data"
SQL_DIR = BASE_DIR / "sql"
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
SQL_TMP_DIR = SQL_DIR / "tmp"

# Ensure directories exist
for dir_path in [INGESTION_DIR, STAGING_DIR, SQL_TMP_DIR]:
    dir_path.mkdir(parents=True, exist_ok=True)


@task(retries=1, retry_delay_seconds=10)
def start_global() -> str:
    """Start the top-level pipeline."""
    return "pipeline_started"


@task(retries=1, retry_delay_seconds=10)
def end_global() -> str:
    """Mark completion of the top-level pipeline."""
    return "pipeline_completed"


# Ingestion Pipeline Tasks
@task(retries=1, retry_delay_seconds=10)
def ingestion_start() -> str:
    """Start the ingestion stage."""
    return "ingestion_started"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo() -> str:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    
    subprocess.run(["curl", "-o", str(output_path), url], check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json() -> str:
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = INGESTION_DIR / "nuclear_plants.json"
    
    subprocess.run(["curl", "-o", str(output_path), url], check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json() -> str:
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = INGESTION_DIR / "thermal_plants.json"
    
    subprocess.run(["curl", "-o", str(output_path), url], check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> str:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = INGESTION_DIR / "death_resources.json"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, "w") as f:
        json.dump(response.json(), f)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(json_path: str) -> str:
    """Extract nuclear plant CSV data from metadata."""
    with open(json_path, "r") as f:
        data = json.load(f)
    
    # Find the CSV resource in the dataset
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear plants metadata")
    
    output_path = INGESTION_DIR / "nuclear.csv"
    subprocess.run(["curl", "-o", str(output_path), csv_url], check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(json_path: str) -> str:
    """Extract thermal plant CSV data from metadata."""
    with open(json_path, "r") as f:
        data = json.load(f)
    
    # Find the CSV resource in the dataset
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in thermal plants metadata")
    
    output_path = INGESTION_DIR / "thermal_plants_.csv"
    subprocess.run(["curl", "-o", str(output_path), csv_url], check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(json_path: str, max_resource: int = 5) -> List[str]:
    """Download death-data files from the resource list."""
    with open(json_path, "r") as f:
        data = json.load(f)
    
    downloaded_files = []
    resources = data.get("resources", [])[:max_resource]
    
    for i, resource in enumerate(resources):
        if resource.get("format", "").lower() == "txt":
            url = resource.get("url")
            if url:
                output_path = INGESTION_DIR / f"death_{i}.txt"
                subprocess.run(["curl", "-o", str(output_path), url], check=True)
                downloaded_files.append(str(output_path))
    
    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def ingestion_end() -> str:
    """End the ingestion stage."""
    return "ingestion_completed"


@flow
def ingestion_pipeline() -> Dict[str, Any]:
    """Execute the ingestion-stage subgraph."""
    start = ingestion_start.submit()
    
    # Parallel downloads
    city_geo_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    thermal_json_future = get_thermal_json.submit()
    death_resources_future = get_death_resource_list.submit()
    
    # Wait for JSON downloads before extracting data
    nuclear_data_future = get_nuclear_data.submit(nuclear_json_future)
    thermal_data_future = get_thermal_data.submit(thermal_json_future)
    death_files_future = get_death_resources.submit(death_resources_future)
    
    # Wait for all tasks to complete
    city_geo = city_geo_future.result()
    nuclear_data = nuclear_data_future.result()
    thermal_data = thermal_data_future.result()
    death_files = death_files_future.result()
    
    end = ingestion_end.submit()
    
    return {
        "city_geo": city_geo,
        "nuclear_data": nuclear_data,
        "thermal_data": thermal_data,
        "death_files": death_files
    }


# Staging Pipeline Tasks
@task(retries=1, retry_delay_seconds=10)
def staging_start() -> str:
    """Start the staging stage."""
    return "staging_started"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(input_path: str) -> str:
    """Clean and transform nuclear plant data."""
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    
    with open(input_path, "r") as infile, open(output_path, "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
        writer.writeheader()
        
        for row in reader:
            # Basic cleaning - remove empty rows and normalize data
            if any(row.values()):
                writer.writerow(row)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(input_path: str) -> str:
    """Clean and transform thermal plant data."""
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    
    with open(input_path, "r") as infile, open(output_path, "w", newline="") as outfile:
        reader = csv.DictReader(infile)
        writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
        writer.writeheader()
        
        for row in reader:
            # Basic cleaning - remove empty rows and normalize data
            if any(row.values()):
                writer.writerow(row)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> None:
    """Create the power plants table."""
    sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity FLOAT,
        location VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    # Execute SQL - using psycopg2 for PostgreSQL
    conn = psycopg2.connect(
        host="localhost",
        database="postgres_default",
        user="postgres",
        password="password"
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> None:
    """Create the deaths table."""
    sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        first_name VARCHAR(100),
        last_name VARCHAR(100),
        death_date DATE,
        location VARCHAR(255),
        city_code VARCHAR(10),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    # Execute SQL
    conn = psycopg2.connect(
        host="localhost",
        database="postgres_default",
        user="postgres",
        password="password"
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[str]) -> Dict[str, Any]:
    """Load death-data files and track imports in Redis."""
    r = redis.Redis(host="localhost", port=6379, db=0)
    
    all_death_data = []
    imported_files = []
    
    for file_path in death_files:
        with open(file_path, "r") as f:
            file_data = f.read()
            all_death_data.append(file_data)
            imported_files.append(file_path)
    
    # Store in Redis
    r.set("death_raw", "\n".join(all_death_data))
    r.set("imported_death_files", ",".join(imported_files))
    
    return {"death_raw_key": "death_raw", "imported_files_key": "imported_death_files"}


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: str) -> str:
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis(host="localhost", port=6379, db=0)
    
    # Get raw death data from Redis
    death_raw = r.get("death_raw").decode("utf-8")
    
    # Load city geo data for lookup
    city_lookup = {}
    with open(city_geo_path, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            city_lookup[row.get("nom_commune", "")] = row.get("code_postal", "")
    
    # Generate SQL insert statements
    sql_statements = []
    for line in death_raw.split("\n"):
        if line.strip():
            # Parse death record (simplified parsing)
            parts = line.split(";")
            if len(parts) >= 3:
                first_name = parts[0].strip()
                last_name = parts[1].strip()
                location = parts[2].strip()
                city_code = city_lookup.get(location, "")
                
                sql = f"INSERT INTO deaths (first_name, last_name, location, city_code) VALUES ('{first_name}', '{last_name}', '{location}', '{city_code}');"
                sql_statements.append(sql)
    
    # Write SQL to file
    output_path = SQL_TMP_DIR / "death_insert.sql"
    with open(output_path, "w") as f:
        f.write("\n".join(sql_statements))
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path: str) -> bool:
    """Decide whether death-data persistence should proceed."""
    with open(sql_path, "r") as f:
        content = f.read()
    
    # Check if there are any SQL statements
    has_data = bool(content.strip() and "INSERT INTO" in content)
    return has_data


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path: str) -> None:
    """Insert death data into PostgreSQL."""
    with open(sql_path, "r") as f:
        sql_content = f.read()
    
    conn = psycopg2.connect(
        host="localhost",
        database="postgres_default",
        user="postgres",
        password="password"
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql_content)
        conn.commit()
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files() -> None:
    """Clean temporary death-data artifacts."""
    r = redis.Redis(host="localhost", port=6379, db=0)
    
    # Clean Redis keys
    r.delete("death_raw")
    r.delete("imported_death_files")
    
    # Clean SQL file
    sql_path = SQL_TMP_DIR / "death_insert.sql"
    if sql_path.exists():
        sql_path.unlink()


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_path: str, thermal_path: str) -> str:
    """Generate SQL insertion statements for plant data."""
    sql_statements = []
    
    # Process nuclear plants
    with open(nuclear_path, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if any(row.values()):
                name = row.get("name", "").replace("'", "''")
                plant_type = "nuclear"
                capacity = row.get("capacity", "0")
                location = row.get("location", "").replace("'", "''")
                
                sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{name}', '{plant_type}', {capacity}, '{location}');"
                sql_statements.append(sql)
    
    # Process thermal plants
    with open(thermal_path, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if any(row.values()):
                name = row.get("name", "").replace("'", "''")
                plant_type = "thermal"
                capacity = row.get("capacity", "0")
                location = row.get("location", "").replace("'", "''")
                
                sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{name}', '{plant_type}', {capacity}, '{location}');"
                sql_statements.append(sql)
    
    # Write SQL to file
    output_path = SQL_TMP_DIR / "plant_insert.sql"
    with open(output_path, "w") as f:
        f.write("\n".join(sql_statements))
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path: str) -> None:
    """Insert plant data into PostgreSQL."""
    with open(sql_path, "r") as f:
        sql_content = f.read()
    
    conn = psycopg2.connect(
        host="localhost",
        database="postgres_default",
        user="postgres",
        password="password"
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql_content)
        conn.commit()
    finally:
        conn.close()


@task(retries=1, retry_delay_seconds=10)
def staging_end() -> str:
    """End the staging stage."""
    return "staging_completed"


@flow
def staging_pipeline(ingestion_outputs: Dict[str, Any]) -> str:
    """Execute the staging-stage subgraph for transformation and persistence."""
    start = staging_start.submit()
    
    # Clean nuclear and thermal data
    nuclear_clean_future = import_nuclear_clean_data.submit(ingestion_outputs["nuclear_data"])
    thermal_clean_future = import_thermal_clean_data.submit(ingestion_outputs["thermal_data"])
    
    # Create tables in parallel
    create_power_plants_future = create_power_plants_table.submit()
    create_death_table_future = create_death_table.submit()
    
    # Wait for clean data
    nuclear_clean = nuclear_clean_future.result()
    thermal_clean = thermal_clean_future.result()
    
    # Process death data
    load_death_future = load_data_from_ingestion.submit(ingestion_outputs["death_files"])
    cleanse_death_future = cleanse_death_data.submit(ingestion_outputs["city_geo"])
    
    # Check if death data exists
    death_sql_path = cleanse_death_future.result()
    has_death_data = death_emptiness_check.submit(death_sql_path)
    
    # Conditional branch for death data
    if has_death_data.result():
        store_deaths_future = store_deaths_in_postgres.submit(death_sql_path)
        clean_death_future = clean_tmp_death_files.submit()
        clean_death_future.result()  # Wait for cleanup
    
    # Process plant data
    plant_sql_future = create_plant_persist_sql_query.submit(nuclear_clean, thermal_clean)
    store_plants_future = store_plants_in_postgres.submit(plant_sql_future.result())
    
    end = staging_end.submit()
    return end.result()


@flow
def global_dag():
    """Main government data integration pipeline."""
    # Start pipeline
    start = start_global.submit()
    
    # Run ingestion pipeline
    ingestion_outputs = ingestion_pipeline()
    
    # Run staging pipeline
    staging_result = staging_pipeline(ingestion_outputs)
    
    # End pipeline
    end = end_global.submit()
    
    return "Pipeline completed successfully"


if __name__ == "__main__":
    # For manual execution - deployment scheduling would be configured separately
    global_dag()