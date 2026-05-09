from prefect import flow, task
import subprocess
import json
import os
import psycopg2
import redis
from pathlib import Path
from typing import List, Optional

# Configuration
BASE_DIR = Path("dags")
DATA_DIR = BASE_DIR / "data"
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
SQL_DIR = BASE_DIR / "sql"
TMP_SQL_DIR = SQL_DIR / "tmp"

# Ensure directories exist
for dir_path in [INGESTION_DIR, STAGING_DIR, TMP_SQL_DIR]:
    dir_path.mkdir(parents=True, exist_ok=True)

# Database connections (assuming Prefect blocks or env vars)
POSTGRES_CONN = "postgresql://user:password@localhost:5432/dbname"
REDIS_CONN = "redis://localhost:6379/0"


@task(retries=1, retry_delay_seconds=10)
def start_global() -> str:
    """Top-level pipeline start marker."""
    return "global_start_token"


@task(retries=1, retry_delay_seconds=10)
def end_global(token: str) -> None:
    """Top-level pipeline end marker."""
    print(f"Global pipeline completed with token: {token}")


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo() -> str:
    """Download city geographic location data via shell command."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    cmd = f"curl -s -L {url} -o {output_path}"
    subprocess.run(cmd, shell=True, check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json() -> str:
    """Download nuclear plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = INGESTION_DIR / "nuclear_plants.json"
    cmd = f"curl -s -L {url} -o {output_path}"
    subprocess.run(cmd, shell=True, check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(metadata_path: str) -> str:
    """Extract nuclear plant CSV data from metadata."""
    with open(metadata_path, 'r') as f:
        metadata = json.load(f)
    
    # Find the CSV resource (simplified logic)
    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource['url']
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear metadata")
    
    output_path = INGESTION_DIR / "nuclear.csv"
    cmd = f"curl -s -L {csv_url} -o {output_path}"
    subprocess.run(cmd, shell=True, check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list() -> str:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = INGESTION_DIR / "death_resources.json"
    cmd = f"curl -s -L {url} -o {output_path}"
    subprocess.run(cmd, shell=True, check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(resources_list_path: str, max_resource: int = 5) -> List[str]:
    """Download death-data files from the resource list."""
    with open(resources_list_path, 'r') as f:
        resources = json.load(f)
    
    downloaded_files = []
    for i, resource in enumerate(resources.get('resources', [])[:max_resource]):
        if resource.get('format', '').lower() in ['txt', 'csv']:
            url = resource['url']
            filename = f"death_{i}.txt"
            output_path = INGESTION_DIR / filename
            cmd = f"curl -s -L {url} -o {output_path}"
            subprocess.run(cmd, shell=True, check=True)
            downloaded_files.append(str(output_path))
    
    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json() -> str:
    """Download thermal plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = INGESTION_DIR / "thermal_plants.json"
    cmd = f"curl -s -L {url} -o {output_path}"
    subprocess.run(cmd, shell=True, check=True)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(metadata_path: str) -> str:
    """Extract thermal plant CSV data from metadata."""
    with open(metadata_path, 'r') as f:
        metadata = json.load(f)
    
    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource['url']
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in thermal metadata")
    
    output_path = INGESTION_DIR / "thermal_plants_.csv"
    cmd = f"curl -s -L {csv_url} -o {output_path}"
    subprocess.run(cmd, shell=True, check=True)
    return str(output_path)


@flow(name="ingestion_pipeline")
def ingestion_pipeline(start_token: str) -> None:
    """Ingestion stage subgraph."""
    # Parallel downloads
    city_geo_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_resource_list_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()
    
    # Dependent extractions (wait for JSON metadata)
    nuclear_data_future = get_nuclear_data.submit(nuclear_json_future)
    death_resources_future = get_death_resources.submit(death_resource_list_future)
    thermal_data_future = get_thermal_data.submit(thermal_json_future)
    
    # Wait for all to complete
    from prefect import gather
    gather(
        city_geo_future,
        nuclear_data_future,
        death_resources_future,
        thermal_data_future
    )


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv: str) -> str:
    """Clean and transform nuclear plant data."""
    # Simplified cleaning logic
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    with open(nuclear_csv, 'r') as infile, open(output_path, 'w') as outfile:
        # Basic cleaning: skip header, remove empty lines
        for line in infile:
            if line.strip() and not line.startswith('id'):
                outfile.write(line)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv: str) -> str:
    """Clean and transform thermal plant data."""
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    with open(thermal_csv, 'r') as infile, open(output_path, 'w') as outfile:
        for line in infile:
            if line.strip() and not line.startswith('id'):
                outfile.write(line)
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table() -> None:
    """Create the power plants table."""
    sql_path = SQL_DIR / "create_power_plant_table.sql"
    if not sql_path.exists():
        # Create default SQL if not exists
        sql = """
        CREATE TABLE IF NOT EXISTS power_plants (
            id SERIAL PRIMARY KEY,
            name VARCHAR(255),
            type VARCHAR(50),
            capacity FLOAT,
            region VARCHAR(100)
        );
        """
        sql_path.write_text(sql)
    
    with psycopg2.connect(POSTGRES_CONN) as conn:
        with conn.cursor() as cur:
            cur.execute(sql_path.read_text())
        conn.commit()


@task(retries=1, retry_delay_seconds=10)
def create_death_table() -> None:
    """Create the deaths table."""
    sql_path = SQL_DIR / "create_death_table.sql"
    if not sql_path.exists():
        sql = """
        CREATE TABLE IF NOT EXISTS deaths (
            id SERIAL PRIMARY KEY,
            date DATE,
            count INTEGER,
            region VARCHAR(100)
        );
        """
        sql_path.write_text(sql)
    
    with psycopg2.connect(POSTGRES_CONN) as conn:
        with conn.cursor() as cur:
            cur.execute(sql_path.read_text())
        conn.commit()


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[str]) -> None:
    """Load death-data files and track imports in Redis."""
    r = redis.from_url(REDIS_CONN)
    
    # Store raw data in Redis
    all_data = []
    for filepath in death_files:
        with open(filepath, 'r') as f:
            for line in f:
                all_data.append(line.strip())
    
    r.set('death_raw', json.dumps(all_data))
    r.set('imported_death_files', json.dumps(death_files))


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: str) -> str:
    """Process raw death data and generate SQL insertion statements."""
    r = redis.from_url(REDIS_CONN)
    raw_data = json.loads(r.get('death_raw') or '[]')
    
    # Load city geo data for region mapping
    city_mapping = {}
    with open(city_geo_path, 'r') as f:
        for line in f:
            parts = line.strip().split(',')
            if len(parts) >= 2:
                city_mapping[parts[0]] = parts[1]
    
    # Generate SQL
    sql_lines = ["INSERT INTO deaths (date, count, region) VALUES"]
    values = []
    for entry in raw_data:
        # Simplified parsing - assumes format: date,count,city_code
        parts = entry.split(',')
        if len(parts) >= 3:
            date, count, city_code = parts[0], parts[1], parts[2]
            region = city_mapping.get(city_code, 'Unknown')
            values.append(f"('{date}', {count}, '{region}')")
    
    if values:
        sql_lines.append(',\n'.join(values) + ';')
    else:
        sql_lines.append(';')  # Empty insert
    
    sql_path = TMP_SQL_DIR / "death_insert.sql"
    sql_path.write_text('\n'.join(sql_lines))
    return str(sql_path)


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path: str) -> bool:
    """Decide whether death-data persistence should proceed."""
    content = Path(sql_path).read_text()
    # Check if there are actual values (not just empty insert)
    has_data = 'VALUES' in content and len(content.split('VALUES')[1].strip()) > 10
    return has_data


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path: str) -> None:
    """Insert death data into PostgreSQL."""
    with psycopg2.connect(POSTGRES_CONN) as conn:
        with conn.cursor() as cur:
            cur.execute(Path(sql_path).read_text())
        conn.commit()


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files() -> None:
    """Clean temporary death-data artifacts."""
    r = redis.from_url(REDIS_CONN)
    r.delete('death_raw')
    r.delete('imported_death_files')
    
    sql_path = TMP_SQL_DIR / "death_insert.sql"
    if sql_path.exists():
        sql_path.unlink()


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(
    nuclear_clean: str, 
    thermal_clean: str
) -> str:
    """Generate SQL insertion statements for plant data."""
    sql_lines = ["INSERT INTO power_plants (name, type, capacity, region) VALUES"]
    values = []
    
    # Process nuclear data
    with open(nuclear_clean, 'r') as f:
        for line in f:
            parts = line.strip().split(',')
            if len(parts) >= 4:
                name, ptype, capacity, region = parts[0], parts[1], parts[2], parts[3]
                values.append(f"('{name}', '{ptype}', {capacity}, '{region}')")
    
    # Process thermal data
    with open(thermal_clean, 'r') as f:
        for line in f:
            parts = line.strip().split(',')
            if len(parts) >= 4:
                name, ptype, capacity, region = parts[0], parts[1], parts[2], parts[3]
                values.append(f"('{name}', '{ptype}', {capacity}, '{region}')")
    
    if values:
        sql_lines.append(',\n'.join(values) + ';')
    else:
        sql_lines.append(';')
    
    sql_path = TMP_SQL_DIR / "plant_insert.sql"
    sql_path.write_text('\n'.join(sql_lines))
    return str(sql_path)


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path: str) -> None:
    """Insert plant data into PostgreSQL."""
    with psycopg2.connect(POSTGRES_CONN) as conn:
        with conn.cursor() as cur:
            cur.execute(Path(sql_path).read_text())
        conn.commit()


@flow(name="staging_pipeline")
def staging_pipeline(ingestion_outputs: dict) -> None:
    """Staging stage subgraph for transformation and persistence."""
    # Parallel imports and table creation
    nuclear_clean_future = import_nuclear_clean_data.submit(
        ingestion_outputs['nuclear_csv']
    )
    thermal_clean_future = import_thermal_clean_data.submit(
        ingestion_outputs['thermal_csv']
    )
    create_power_table_future = create_power_plants_table.submit()
    create_death_table_future = create_death_table.submit()
    
    # Wait for tables to be created before loading data
    from prefect import gather
    gather(create_power_table_future, create_death_table_future)
    
    # Death data pipeline
    load_data_future = load_data_from_ingestion.submit(
        ingestion_outputs['death_files']
    )
    cleanse_future = cleanse_death_data.submit(
        ingestion_outputs['city_geo_path'],
        wait_for=[load_data_future]
    )
    death_check_future = death_emptiness_check.submit(
        cleanse_future
    )
    
    # Plant data pipeline (depends on clean data)
    plant_sql_future = create_plant_persist_sql_query.submit(
        nuclear_clean_future,
        thermal_clean_future
    )
    store_plants_future = store_plants_in_postgres.submit(
        plant_sql_future
    )
    
    # Conditional death persistence
    death_check_result = death_check_future.result()
    
    if death_check_result:
        store_deaths_future = store_deaths_in_postgres.submit(
            cleanse_future
        )
        clean_tmp_future = clean_tmp_death_files.submit(
            wait_for=[store_deaths_future]
        )
        # Wait for death cleanup
        clean_tmp_future.result()
    else:
        # Skip death persistence, just clean Redis
        clean_tmp_future = clean_tmp_death_files.submit()
        clean_tmp_future.result()
    
    # Wait for plant storage to complete
    store_plants_future.result()


@flow(name="global_dag")
def global_dag() -> None:
    """Main pipeline orchestration."""
    start_token = start_global()
    
    # Run ingestion stage
    ingestion_pipeline(start_token)
    
    # Prepare ingestion outputs for staging
    ingestion_outputs = {
        'nuclear_csv': str(INGESTION_DIR / "nuclear.csv"),
        'thermal_csv': str(INGESTION_DIR / "thermal_plants_.csv"),
        'death_files': [str(f) for f in INGESTION_DIR.glob("death_*.txt")],
        'city_geo_path': str(INGESTION_DIR / "city_geo_loc.csv")
    }
    
    # Run staging stage
    staging_pipeline(ingestion_outputs)
    
    end_global(start_token)


if __name__ == '__main__':
    # Local execution
    global_dag()