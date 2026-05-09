import json
import os
import subprocess
import time
from typing import List, Dict, Any

import pandas as pd
import requests
from dagster import (
    OpExecutionContext,
    job,
    op,
    graph,
    In,
    Out,
    Nothing,
    DynamicOut,
    DynamicOutput,
    OpDefinition,
    GraphDefinition,
    get_dagster_logger,
    RetryPolicy,
)
from dagster._utils import file_relative_path

logger = get_dagster_logger()

# --- Resources and Configurations ---
# Assuming resources are defined elsewhere or using defaults.
# For simplicity, we'll use environment variables or hardcoded paths.

DATA_DIR = os.getenv("DATA_DIR", "dags/data")
SQL_DIR = os.getenv("SQL_DIR", "dags/sql")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
POSTGRES_CONN_STRING = os.getenv("POSTGRES_CONN_STRING", "postgresql://user:pass@localhost/db")

# --- Helper Functions ---
def download_file(url: str, output_path: str):
    """Download a file from a URL."""
    response = requests.get(url, stream=True)
    response.raise_for_status()
    with open(output_path, 'wb') as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
    logger.info(f"Downloaded {url} to {output_path}")

def extract_csv_from_json(json_path: str, output_path: str, resource_key: str = "resources"):
    """Extract CSV URL from JSON metadata and download it."""
    with open(json_path, 'r') as f:
        data = json.load(f)
    # Assuming the JSON has a list of resources with a 'url' field for CSV
    csv_url = None
    for resource in data.get(resource_key, []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    if not csv_url:
        raise ValueError(f"No CSV resource found in {json_path}")
    download_file(csv_url, output_path)

def fetch_death_resources_list(api_url: str, output_path: str):
    """Fetch the list of death-data resources from API."""
    response = requests.get(api_url)
    response.raise_for_status()
    data = response.json()
    with open(output_path, 'w') as f:
        json.dump(data, f)
    logger.info(f"Saved death resources list to {output_path}")

def download_death_resources(json_path: str, max_resources: int = 5):
    """Download death-data files from the resource list."""
    with open(json_path, 'r') as f:
        data = json.load(f)
    resources = data.get("resources", [])
    count = 0
    for resource in resources:
        if count >= max_resources:
            break
        url = resource.get("url")
        if url and resource.get("format", "").lower() == "txt":
            filename = f"death_{count}.txt"
            output_path = os.path.join(DATA_DIR, "ingestion", filename)
            download_file(url, output_path)
            count += 1
    logger.info(f"Downloaded {count} death resources")

def clean_nuclear_data(input_path: str, output_path: str):
    """Clean and transform nuclear plant data."""
    df = pd.read_csv(input_path)
    # Example cleaning: drop duplicates, rename columns, etc.
    df_clean = df.drop_duplicates()
    df_clean.to_csv(output_path, index=False)
    logger.info(f"Cleaned nuclear data saved to {output_path}")

def clean_thermal_data(input_path: str, output_path: str):
    """Clean and transform thermal plant data."""
    df = pd.read_csv(input_path)
    df_clean = df.drop_duplicates()
    df_clean.to_csv(output_path, index=False)
    logger.info(f"Cleaned thermal data saved to {output_path}")

def load_death_data_to_redis(death_files_pattern: str):
    """Load death-data files and track imports in Redis."""
    import redis
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    # Simulate loading data
    r.set("death_raw", "sample_data")
    r.set("imported_death_files", "true")
    logger.info("Death data loaded to Redis")

def cleanse_death_data(city_geo_path: str):
    """Process raw death data and generate SQL insertion statements."""
    # Simulate processing
    sql_content = "INSERT INTO deaths (id, city, date) VALUES (1, 'Paris', '2023-01-01');"
    output_path = os.path.join(SQL_DIR, "tmp", "death_insert.sql")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        f.write(sql_content)
    logger.info(f"Generated death SQL at {output_path}")

def death_emptiness_check(sql_path: str) -> bool:
    """Check if the SQL file is empty."""
    if os.path.exists(sql_path):
        with open(sql_path, 'r') as f:
            content = f.read().strip()
        return len(content) > 0
    return False

def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    import redis
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    r.delete("death_raw")
    r.delete("imported_death_files")
    # Also remove SQL file
    sql_path = os.path.join(SQL_DIR, "tmp", "death_insert.sql")
    if os.path.exists(sql_path):
        os.remove(sql_path)
    logger.info("Cleaned temporary death files")

def create_plant_persist_sql(thermal_path: str, nuclear_path: str, output_path: str):
    """Generate SQL insertion statements for plant data."""
    # Simulate merging and generating SQL
    sql_content = "INSERT INTO power_plants (id, name, type) VALUES (1, 'Plant A', 'thermal');"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        f.write(sql_content)
    logger.info(f"Generated plant SQL at {output_path}")

def execute_sql_query(sql_file_path: str):
    """Execute SQL from a file against PostgreSQL."""
    import psycopg2
    with open(sql_file_path, 'r') as f:
        sql = f.read()
    conn = psycopg2.connect(POSTGRES_CONN_STRING)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
        logger.info(f"Executed SQL from {sql_file_path}")
    finally:
        conn.close()

# --- Ops for Ingestion Pipeline ---
@op(out=Out(Nothing))
def start_global(context: OpExecutionContext):
    """Start the top-level pipeline."""
    logger.info("Starting global pipeline")

@op(out=Out(Nothing))
def end_global(context: OpExecutionContext):
    """Mark completion of the top-level pipeline."""
    logger.info("Global pipeline completed")

@op(out=Out(Nothing))
def ingestion_pipeline_start(context: OpExecutionContext):
    """Start the ingestion stage."""
    logger.info("Starting ingestion pipeline")

@op(out=Out(Nothing))
def ingestion_pipeline_end(context: OpExecutionContext):
    """End the ingestion stage."""
    logger.info("Ingestion pipeline completed")

@op(out=Out(Nothing))
def get_city_code_geo(context: OpExecutionContext):
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = os.path.join(DATA_DIR, "ingestion", "city_geo_loc.csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    download_file(url, output_path)

@op(out=Out(Nothing))
def get_nuclear_json(context: OpExecutionContext):
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = os.path.join(DATA_DIR, "ingestion", "nuclear_plants.json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    download_file(url, output_path)

@op(out=Out(Nothing))
def get_nuclear_data(context: OpExecutionContext):
    """Extract nuclear plant CSV data from metadata."""
    json_path = os.path.join(DATA_DIR, "ingestion", "nuclear_plants.json")
    output_path = os.path.join(DATA_DIR, "ingestion", "nuclear.csv")
    extract_csv_from_json(json_path, output_path)

@op(out=Out(Nothing))
def get_death_resource_list(context: OpExecutionContext):
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = os.path.join(DATA_DIR, "ingestion", "death_resources.json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    fetch_death_resources_list(url, output_path)

@op(out=Out(Nothing))
def get_death_resources(context: OpExecutionContext):
    """Download death-data files from the resource list."""
    json_path = os.path.join(DATA_DIR, "ingestion", "death_resources.json")
    download_death_resources(json_path, max_resources=5)

@op(out=Out(Nothing))
def get_thermal_json(context: OpExecutionContext):
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = os.path.join(DATA_DIR, "ingestion", "thermal_plants.json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    download_file(url, output_path)

@op(out=Out(Nothing))
def get_thermal_data(context: OpExecutionContext):
    """Extract thermal plant CSV data from metadata."""
    json_path = os.path.join(DATA_DIR, "ingestion", "thermal_plants.json")
    output_path = os.path.join(DATA_DIR, "ingestion", "thermal_plants_.csv")
    extract_csv_from_json(json_path, output_path)

@graph
def ingestion_pipeline():
    """Ingestion stage subgraph."""
    start = ingestion_pipeline_start()
    city = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_list = get_death_resource_list()
    thermal_json = get_thermal_json()
    start >> [city, nuclear_json, death_list, thermal_json]
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_list)
    thermal_data = get_thermal_data(thermal_json)
    end = ingestion_pipeline_end()
    [nuclear_data, death_resources, thermal_data, city] >> end

# --- Ops for Staging Pipeline ---
@op(out=Out(Nothing))
def staging_pipeline_start(context: OpExecutionContext):
    """Start the staging stage."""
    logger.info("Starting staging pipeline")

@op(out=Out(Nothing))
def staging_pipeline_end(context: OpExecutionContext):
    """End the staging stage."""
    logger.info("Staging pipeline completed")

@op(out=Out(Nothing))
def import_nuclear_clean_data(context: OpExecutionContext):
    """Clean and transform nuclear plant data."""
    input_path = os.path.join(DATA_DIR, "ingestion", "nuclear.csv")
    output_path = os.path.join(DATA_DIR, "staging", "nuclear_clean_datas.csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    clean_nuclear_data(input_path, output_path)

@op(out=Out(Nothing))
def import_thermal_clean_data(context: OpExecutionContext):
    """Clean and transform thermal plant data."""
    input_path = os.path.join(DATA_DIR, "ingestion", "thermal_plants_.csv")
    output_path = os.path.join(DATA_DIR, "staging", "thermal_plants_clean.csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    clean_thermal_data(input_path, output_path)

@op(out=Out(Nothing))
def create_power_plants_table(context: OpExecutionContext):
    """Create the power plants table."""
    sql_path = file_relative_path(__file__, "dags/sql/create_power_plant_table.sql")
    execute_sql_query(sql_path)

@op(out=Out(Nothing))
def create_death_table(context: OpExecutionContext):
    """Create the deaths table."""
    sql_path = file_relative_path(__file__, "dags/sql/create_death_table.sql")
    execute_sql_query(sql_path)

@op(out=Out(Nothing))
def load_data_from_ingestion(context: OpExecutionContext):
    """Load death-data files and track imports in Redis."""
    death_files_pattern = os.path.join(DATA_DIR, "ingestion", "death_*.txt")
    load_death_data_to_redis(death_files_pattern)

@op(out=Out(Nothing))
def cleanse_death_data_op(context: OpExecutionContext):
    """Process raw death data and generate SQL insertion statements."""
    city_geo_path = os.path.join(DATA_DIR, "ingestion", "city_geo_loc.csv")
    cleanse_death_data(city_geo_path)

@op(out=Out(bool))
def death_emptiness_check_op(context: OpExecutionContext):
    """Decide whether death-data persistence should proceed."""
    sql_path = os.path.join(SQL_DIR, "tmp", "death_insert.sql")
    return death_emptiness_check(sql_path)

@op(out=Out(Nothing))
def store_deaths_in_postgres(context: OpExecutionContext):
    """Insert death data into PostgreSQL."""
    sql_path = os.path.join(SQL_DIR, "tmp", "death_insert.sql")
    execute_sql_query(sql_path)

@op(out=Out(Nothing))
def clean_tmp_death_files_op(context: OpExecutionContext):
    """Clean temporary death-data artifacts."""
    clean_tmp_death_files()

@op(out=Out(Nothing))
def create_plant_persist_sql_query(context: OpExecutionContext):
    """Generate SQL insertion statements for plant data."""
    thermal_path = os.path.join(DATA_DIR, "staging", "thermal_plants_clean.csv")
    nuclear_path = os.path.join(DATA_DIR, "staging", "nuclear_clean_datas.csv")
    output_path = os.path.join(SQL_DIR, "tmp", "plant_insert.sql")
    create_plant_persist_sql(thermal_path, nuclear_path, output_path)

@op(out=Out(Nothing))
def store_plants_in_postgres(context: OpExecutionContext):
    """Insert plant data into PostgreSQL."""
    sql_path = os.path.join(SQL_DIR, "tmp", "plant_insert.sql")
    execute_sql_query(sql_path)

@graph
def staging_pipeline():
    """Staging stage subgraph."""
    start = staging_pipeline_start()
    nuclear_clean = import_nuclear_clean_data()
    thermal_clean = import_thermal_clean_data()
    create_power_table = create_power_plants_table()
    create_death_table_op = create_death_table()
    start >> [nuclear_clean, thermal_clean, create_power_table, create_death_table_op]
    nuclear_clean >> thermal_clean
    thermal_clean >> create_power_table
    load_data = load_data_from_ingestion()
    create_death_table_op >> load_data
    cleanse_data = cleanse_death_data_op(load_data)
    emptiness_check = death_emptiness_check_op(cleanse_data)
    store_deaths = store_deaths_in_postgres(emptiness_check)
    clean_tmp = clean_tmp_death_files_op(store_deaths)
    create_plant_sql = create_plant_persist_sql_query(create_power_table)
    store_plants = store_plants_in_postgres(create_plant_sql)
    end = staging_pipeline_end()
    [clean_tmp, store_plants] >> end
    emptiness_check >> end  # Skip branch if empty

# --- Main Job ---
@job(
    retry_policy=RetryPolicy(max_retries=1, delay=10)
)
def global_dag():
    """Main pipeline connecting ingestion and staging."""
    start = start_global()
    ingestion = ingestion_pipeline()
    staging = staging_pipeline()
    end = end_global()
    start >> ingestion >> staging >> end

if __name__ == "__main__":
    result = global_dag.execute_in_process()
    print(result.success)