import os
import json
import subprocess
import requests
import time
import redis
import psycopg2
from pathlib import Path
from typing import List, Dict, Any, Optional
from prefect import flow, task


# Configuration
BASE_DIR = Path("dags")
DATA_DIR = BASE_DIR / "data"
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
SQL_DIR = BASE_DIR / "sql"
SQL_TMP_DIR = SQL_DIR / "tmp"

# Create directories if they don't exist
for dir_path in [INGESTION_DIR, STAGING_DIR, SQL_TMP_DIR]:
    dir_path.mkdir(parents=True, exist_ok=True)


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
        raise Exception(f"Failed to download nuclear JSON: {result.stderr}")
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: str):
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, 'r') as f:
        data = json.load(f)
    
    # Find the CSV resource in the dataset
    csv_url = None
    for resource in data.get('resources', []):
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
        data = json.load(f)
    
    downloaded_files = []
    for i, resource in enumerate(data.get('resources', [])[:max_resource]):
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
        raise Exception(f"Failed to download thermal JSON: {result.stderr}")
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: str):
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, 'r') as f:
        data = json.load(f)
    
    # Find the CSV resource in the dataset
    csv_url = None
    for resource in data.get('resources', []):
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


@task
def ingestion_end():
    """End the ingestion stage."""
    return "ingestion_completed"


# Staging Pipeline Tasks
@task
def staging_start():
    """Start the staging stage."""
    return "staging_started"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_path: str):
    """Clean and transform nuclear plant data."""
    import pandas as pd
    
    df = pd.read_csv(nuclear_csv_path)
    # Basic cleaning - remove nulls, standardize columns
    df = df.dropna()
    df.columns = [col.lower().replace(' ', '_') for col in df.columns]
    
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    df.to_csv(output_path, index=False)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_path: str):
    """Clean and transform thermal plant data."""
    import pandas as pd
    
    df = pd.read_csv(thermal_csv_path)
    # Basic cleaning - remove nulls, standardize columns
    df = df.dropna()
    df.columns = [col.lower().replace(' ', '_') for col in df.columns]
    
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    df.to_csv(output_path, index=False)
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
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
    
    # Execute SQL - using dummy connection for now
    conn = psycopg2.connect(
        host="localhost",
        database="postgres_default",
        user="postgres",
        password="password"
    )
    
    with conn.cursor() as cur:
        cur.execute(sql)
    
    conn.commit()
    conn.close()
    
    return "power_plants_table_created"


@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        age INTEGER,
        city VARCHAR(255),
        death_date DATE,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    # Execute SQL - using dummy connection for now
    conn = psycopg2.connect(
        host="localhost",
        database="postgres_default",
        user="postgres",
        password="password"
    )
    
    with conn.cursor() as cur:
        cur.execute(sql)
    
    conn.commit()
    conn.close()
    
    return "death_table_created"


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[str]):
    """Load death-data files and track imports in Redis."""
    r = redis.Redis(host='localhost', port=6379, db=0)
    
    all_death_data = []
    imported_files = []
    
    for file_path in death_files:
        with open(file_path, 'r') as f:
            data = f.read()
            all_death_data.append(data)
            imported_files.append(file_path)
    
    # Store in Redis
    r.set('death_raw', '\n'.join(all_death_data))
    r.set('imported_death_files', json.dumps(imported_files))
    
    return "death_data_loaded"


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: str):
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis(host='localhost', port=6379, db=0)
    
    death_raw = r.get('death_raw').decode('utf-8')
    
    # Process death data (simplified)
    lines = death_raw.strip().split('\n')
    sql_statements = []
    
    for line in lines:
        if line.strip():
            # Generate INSERT statement (simplified)
            sql = f"INSERT INTO deaths (name, age, city, death_date) VALUES ('{line}', 0, 'Unknown', CURRENT_DATE);"
            sql_statements.append(sql)
    
    output_path = SQL_TMP_DIR / "death_insert.sql"
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(death_sql_path: str):
    """Decide whether death-data persistence should proceed."""
    with open(death_sql_path, 'r') as f:
        content = f.read().strip()
    
    # Return True if there's data to insert
    return len(content) > 0


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(death_sql_path: str):
    """Insert death data into PostgreSQL."""
    with open(death_sql_path, 'r') as f:
        sql_statements = f.read()
    
    conn = psycopg2.connect(
        host="localhost",
        database="postgres_default",
        user="postgres",
        password="password"
    )
    
    with conn.cursor() as cur:
        cur.execute(sql_statements)
    
    conn.commit()
    conn.close()
    
    return "deaths_stored"


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    r = redis.Redis(host='localhost', port=6379, db=0)
    
    # Clean Redis
    r.delete('death_raw')
    r.delete('imported_death_files')
    
    # Clean SQL file
    death_sql_path = SQL_TMP_DIR / "death_insert.sql"
    if death_sql_path.exists():
        death_sql_path.unlink()
    
    return "tmp_death_files_cleaned"


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_clean_path: str, thermal_clean_path: str):
    """Generate SQL insertion statements for plant data."""
    import pandas as pd
    
    # Read both datasets
    nuclear_df = pd.read_csv(nuclear_clean_path)
    thermal_df = pd.read_csv(thermal_clean_path)
    
    # Combine and generate SQL
    sql_statements = []
    
    for _, row in nuclear_df.iterrows():
        sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', 'Unknown')}', 'nuclear', {row.get('capacity', 0)}, '{row.get('location', 'Unknown')}');"
        sql_statements.append(sql)
    
    for _, row in thermal_df.iterrows():
        sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', 'Unknown')}', 'thermal', {row.get('capacity', 0)}, '{row.get('location', 'Unknown')}');"
        sql_statements.append(sql)
    
    output_path = SQL_TMP_DIR / "plant_insert.sql"
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(plant_sql_path: str):
    """Insert plant data into PostgreSQL."""
    with open(plant_sql_path, 'r') as f:
        sql_statements = f.read()
    
    conn = psycopg2.connect(
        host="localhost",
        database="postgres_default",
        user="postgres",
        password="password"
    )
    
    with conn.cursor() as cur:
        cur.execute(sql_statements)
    
    conn.commit()
    conn.close()
    
    return "plants_stored"


@task
def staging_end():
    """End the staging stage."""
    return "staging_completed"


# Sub-flows
@flow(name="ingestion_pipeline")
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    start = ingestion_start.submit()
    
    # Parallel data fetching
    city_geo_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_resources_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()
    
    # Process fetched data
    nuclear_data_future = get_nuclear_data.submit(nuclear_json_future)
    death_files_future = get_death_resources.submit(death_resources_future)
    thermal_data_future = get_thermal_data.submit(thermal_json_future)
    
    # Wait for all to complete
    end = ingestion_end.submit(wait_for=[nuclear_data_future, death_files_future, thermal_data_future, city_geo_future])
    
    return {
        "city_geo": city_geo_future.result(),
        "nuclear_csv": nuclear_data_future.result(),
        "death_files": death_files_future.result(),
        "thermal_csv": thermal_data_future.result()
    }


@flow(name="staging_pipeline")
def staging_pipeline(ingestion_outputs: Dict[str, Any]):
    """Execute the staging-stage subgraph for transformation and persistence."""
    start = staging_start.submit()
    
    # Clean plant data
    nuclear_clean_future = import_nuclear_clean_data.submit(ingestion_outputs["nuclear_csv"])
    thermal_clean_future = import_thermal_clean_data.submit(wait_for=[nuclear_clean_future], 
                                                           csv_path=ingestion_outputs["thermal_csv"])
    
    # Create tables
    power_plants_table_future = create_power_plants_table.submit(wait_for=[thermal_clean_future])
    death_table_future = create_death_table.submit()
    
    # Process death data
    load_death_future = load_data_from_ingestion.submit(wait_for=[death_table_future], 
                                                       death_files=ingestion_outputs["death_files"])
    cleanse_death_future = cleanse_death_data.submit(wait_for=[load_death_future], 
                                                    city_geo_path=ingestion_outputs["city_geo"])
    
    # Check if death data exists and conditionally store
    has_death_data = death_emptiness_check.submit(cleanse_death_future)
    
    # Branch for death data storage
    store_deaths_future = store_deaths_in_postgres.submit(cleanse_death_future, 
                                                         wait_for=[has_death_data])
    clean_death_future = clean_tmp_death_files.submit(wait_for=[store_deaths_future])
    
    # Process plant data
    plant_sql_future = create_plant_persist_sql_query.submit(
        nuclear_clean_path=nuclear_clean_future.result(),
        thermal_clean_path=thermal_clean_future.result()
    )
    store_plants_future = store_plants_in_postgres.submit(plant_sql_future)
    
    # End staging
    end = staging_end.submit(wait_for=[clean_death_future, store_plants_future])
    
    return "staging_completed"


# Main flow
@flow(name="global_dag")
def global_dag():
    """Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading."""
    # Start the pipeline
    start = "pipeline_started"
    
    # Execute ingestion stage
    ingestion_results = ingestion_pipeline()
    
    # Execute staging stage
    staging_results = staging_pipeline(ingestion_results)
    
    # End the pipeline
    end = "pipeline_completed"
    
    return end


if __name__ == "__main__":
    # For manual execution - deployment scheduling would be configured separately
    global_dag()