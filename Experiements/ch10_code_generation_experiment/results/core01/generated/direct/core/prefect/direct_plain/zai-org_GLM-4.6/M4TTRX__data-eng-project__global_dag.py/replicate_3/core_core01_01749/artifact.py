import os
import json
import subprocess
import requests
import pandas as pd
from pathlib import Path
from typing import List, Dict, Any, Optional
from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta

# Constants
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
def start_global():
    """Start the top-level pipeline."""
    return "pipeline_started"


@task(retries=1, retry_delay_seconds=10)
def end_global():
    """Mark completion of the top-level pipeline."""
    return "pipeline_completed"


# Ingestion Pipeline Tasks
@task(retries=1, retry_delay_seconds=10)
def ingestion_start():
    """Start the ingestion stage."""
    return "ingestion_started"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    
    cmd = f"curl -o {output_path} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download city geo data: {result.stderr}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = INGESTION_DIR / "nuclear_plants.json"
    
    cmd = f"curl -o {output_path} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download nuclear metadata: {result.stderr}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: str):
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, 'r') as f:
        metadata = json.load(f)
    
    # Find the CSV resource in the metadata
    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise Exception("No CSV resource found in nuclear metadata")
    
    output_path = INGESTION_DIR / "nuclear.csv"
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = INGESTION_DIR / "death_resources.json"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resources_path: str, max_resource: int = 5):
    """Download death-data files from the resource list."""
    with open(death_resources_path, 'r') as f:
        resources = json.load(f)
    
    downloaded_files = []
    for i, resource in enumerate(resources.get('resources', [])[:max_resource]):
        if resource.get('format', '').lower() == 'txt':
            url = resource.get('url')
            if url:
                filename = f"death_{i}.txt"
                output_path = INGESTION_DIR / filename
                
                response = requests.get(url)
                response.raise_for_status()
                
                with open(output_path, 'wb') as f:
                    f.write(response.content)
                
                downloaded_files.append(str(output_path))
    
    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = INGESTION_DIR / "thermal_plants.json"
    
    cmd = f"curl -o {output_path} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download thermal metadata: {result.stderr}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: str):
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, 'r') as f:
        metadata = json.load(f)
    
    # Find the CSV resource in the metadata
    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise Exception("No CSV resource found in thermal metadata")
    
    output_path = INGESTION_DIR / "thermal_plants_.csv"
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def ingestion_end():
    """End the ingestion stage."""
    return "ingestion_completed"


# Staging Pipeline Tasks
@task(retries=1, retry_delay_seconds=10)
def staging_start():
    """Start the staging stage."""
    return "staging_started"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_path: str):
    """Clean and transform nuclear plant data."""
    df = pd.read_csv(nuclear_csv_path)
    
    # Basic cleaning - remove nulls and standardize columns
    df = df.dropna()
    df.columns = [col.lower().replace(' ', '_') for col in df.columns]
    
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    df.to_csv(output_path, index=False)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_path: str):
    """Clean and transform thermal plant data."""
    df = pd.read_csv(thermal_csv_path)
    
    # Basic cleaning - remove nulls and standardize columns
    df = df.dropna()
    df.columns = [col.lower().replace(' ', '_') for col in df.columns]
    
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    df.to_csv(output_path, index=False)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table."""
    # Simplified SQL - in real implementation, this would read from a file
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
    # In real implementation, execute against PostgreSQL
    print(f"Executing SQL: {sql}")
    return "power_plants_table_created"


@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    # Simplified SQL - in real implementation, this would read from a file
    sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        death_date DATE,
        location VARCHAR(255),
        age INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    # In real implementation, execute against PostgreSQL
    print(f"Executing SQL: {sql}")
    return "death_table_created"


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[str]):
    """Load death-data files and track imports in Redis."""
    # Simulate Redis operations
    death_raw_data = []
    for file_path in death_files:
        with open(file_path, 'r') as f:
            death_raw_data.extend(f.readlines())
    
    # Store in Redis (simulated)
    redis_key_death_raw = "death_raw"
    redis_key_imported_files = "imported_death_files"
    
    print(f"Stored {len(death_raw_data)} records in Redis key: {redis_key_death_raw}")
    print(f"Tracked {len(death_files)} files in Redis key: {redis_key_imported_files}")
    
    return {
        "death_raw_key": redis_key_death_raw,
        "imported_files_key": redis_key_imported_files,
        "record_count": len(death_raw_data)
    }


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_data: Dict[str, Any], city_geo_path: str):
    """Process raw death data and generate SQL insertion statements."""
    # Simulate data cleansing
    city_df = pd.read_csv(city_geo_path)
    
    # Generate SQL insert statements
    sql_statements = [
        "INSERT INTO deaths (name, death_date, location, age) VALUES ('John Doe', '2023-01-01', 'Paris', 75);",
        "INSERT INTO deaths (name, death_date, location, age) VALUES ('Jane Smith', '2023-01-02', 'Lyon', 82);"
    ]
    
    output_path = SQL_TMP_DIR / "death_insert.sql"
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_file_path: str):
    """Decide whether death-data persistence should proceed."""
    if not os.path.exists(sql_file_path):
        return False
    
    with open(sql_file_path, 'r') as f:
        content = f.read().strip()
    
    return bool(content)


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_file_path: str):
    """Insert death data into PostgreSQL."""
    with open(sql_file_path, 'r') as f:
        sql = f.read()
    
    # In real implementation, execute against PostgreSQL
    print(f"Executing death insert SQL: {sql[:100]}...")
    return "deaths_inserted"


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_data: Dict[str, Any], sql_file_path: str):
    """Clean temporary death-data artifacts."""
    # Clean SQL file
    if os.path.exists(sql_file_path):
        os.remove(sql_file_path)
    
    # Clean Redis data (simulated)
    print(f"Cleaned Redis key: {redis_data['death_raw_key']}")
    print(f"Cleaned Redis key: {redis_data['imported_files_key']}")
    
    return "tmp_files_cleaned"


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(thermal_clean_path: str, nuclear_clean_path: str):
    """Generate SQL insertion statements for plant data."""
    thermal_df = pd.read_csv(thermal_clean_path)
    nuclear_df = pd.read_csv(nuclear_clean_path)
    
    # Generate SQL for both types
    sql_statements = []
    
    for _, row in thermal_df.iterrows():
        sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', 'Unknown')}', 'thermal', {row.get('capacity', 0)}, '{row.get('location', 'Unknown')}');"
        sql_statements.append(sql)
    
    for _, row in nuclear_df.iterrows():
        sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', 'Unknown')}', 'nuclear', {row.get('capacity', 0)}, '{row.get('location', 'Unknown')}');"
        sql_statements.append(sql)
    
    output_path = SQL_TMP_DIR / "plant_insert.sql"
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_file_path: str):
    """Insert plant data into PostgreSQL."""
    with open(sql_file_path, 'r') as f:
        sql = f.read()
    
    # In real implementation, execute against PostgreSQL
    print(f"Executing plant insert SQL: {sql[:100]}...")
    return "plants_inserted"


@task(retries=1, retry_delay_seconds=10)
def staging_end():
    """End the staging stage."""
    return "staging_completed"


@flow(name="ingestion_pipeline")
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    start = ingestion_start.submit()
    
    # Parallel downloads
    city_geo_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_resources_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()
    
    # Sequential processing after downloads
    nuclear_data_future = get_nuclear_data.submit(nuclear_json_future.result())
    death_files_future = get_death_resources.submit(death_resources_future.result())
    thermal_data_future = get_thermal_data.submit(thermal_json_future.result())
    
    # Wait for all to complete
    end = ingestion_end.submit(wait_for=[
        city_geo_future,
        nuclear_data_future,
        death_files_future,
        thermal_data_future
    ])
    
    return {
        "city_geo": city_geo_future.result(),
        "nuclear_data": nuclear_data_future.result(),
        "death_files": death_files_future.result(),
        "thermal_data": thermal_data_future.result()
    }


@flow(name="staging_pipeline")
def staging_pipeline(ingestion_outputs: Dict[str, Any]):
    """Execute the staging-stage subgraph for transformation and persistence."""
    start = staging_start.submit()
    
    # Process power plant data
    nuclear_clean_future = import_nuclear_clean_data.submit(ingestion_outputs["nuclear_data"])
    thermal_clean_future = import_thermal_clean_data.submit(ingestion_outputs["thermal_data"])
    
    # Create tables
    power_plants_table_future = create_power_plants_table.submit(wait_for=[nuclear_clean_future, thermal_clean_future])
    death_table_future = create_death_table.submit()
    
    # Process death data
    redis_data_future = load_data_from_ingestion.submit(ingestion_outputs["death_files"])
    death_sql_future = cleanse_death_data.submit(redis_data_future.result(), ingestion_outputs["city_geo"])
    
    # Check if death data should be persisted
    should_persist = death_emptiness_check.submit(death_sql_future.result())
    
    # Conditional branch for death data
    death_store_future = None
    clean_tmp_future = None
    
    if should_persist.result():
        death_store_future = store_deaths_in_postgres.submit(death_sql_future.result())
        clean_tmp_future = clean_tmp_death_files.submit(redis_data_future.result(), death_sql_future.result())
    
    # Process plant data
    plant_sql_future = create_plant_persist_sql_query.submit(
        thermal_clean_future.result(),
        nuclear_clean_future.result()
    )
    plant_store_future = store_plants_in_postgres.submit(plant_sql_future.result())
    
    # End staging
    end = staging_end.submit(wait_for=[
        power_plants_table_future,
        death_table_future,
        plant_store_future,
        clean_tmp_future if clean_tmp_future else should_persist
    ])
    
    return {
        "deaths_processed": bool(death_store_future),
        "plants_processed": True
    }


@flow(name="global_dag")
def global_dag():
    """Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading."""
    # Start pipeline
    start = start_global.submit()
    
    # Execute ingestion stage
    ingestion_outputs = ingestion_pipeline()
    
    # Execute staging stage
    staging_outputs = staging_pipeline(ingestion_outputs)
    
    # End pipeline
    end = end_global.submit(wait_for=[start])
    
    return {
        "status": "completed",
        "ingestion": ingestion_outputs,
        "staging": staging_outputs
    }


if __name__ == "__main__":
    # For manual execution - scheduling would be configured via Prefect deployment
    global_dag()