import json
import os
import subprocess
import tempfile
from typing import List, Dict, Any

import pandas as pd
import requests
from dagster import (
    OpExecutionContext,
    job,
    op,
    graph,
    In,
    Nothing,
    Out,
    OpDefinition,
    GraphDefinition,
    RetryPolicy,
    resource,
    Field,
    StringSource,
)
from dagster._utils import file_relative_path

# --- Resources ---

@resource(config_schema={"host": Field(StringSource, default_value="localhost"), "port": Field(int, default_value=5432), "database": Field(StringSource, default_value="postgres"), "user": Field(StringSource, default_value="postgres"), "password": Field(StringSource, default_value="")})
def postgres_resource(context):
    """Minimal PostgreSQL resource."""
    return {
        "host": context.resource_config["host"],
        "port": context.resource_config["port"],
        "database": context.resource_config["database"],
        "user": context.resource_config["user"],
        "password": context.resource_config["password"],
    }

@resource(config_schema={"host": Field(StringSource, default_value="localhost"), "port": Field(int, default_value=6379)})
def redis_resource(context):
    """Minimal Redis resource."""
    return {
        "host": context.resource_config["host"],
        "port": context.resource_config["port"],
    }

# --- Helper functions ---

def download_file(url: str, output_path: str):
    """Download a file from a URL."""
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'wb') as f:
        f.write(response.content)

def extract_csv_from_json(json_path: str, output_path: str, resource_key: str = "url"):
    """Extract CSV URL from JSON metadata and download it."""
    with open(json_path, 'r') as f:
        data = json.load(f)
    # Assume the JSON has a 'resources' list with a 'url' field for CSV
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get(resource_key)
            break
    if not csv_url:
        raise ValueError(f"No CSV resource found in {json_path}")
    download_file(csv_url, output_path)

def download_death_resources(resource_list_path: str, max_resources: int = 5):
    """Download death data files from resource list."""
    with open(resource_list_path, 'r') as f:
        data = json.load(f)
    resources = data.get("resources", [])
    downloaded_files = []
    for i, res in enumerate(resources[:max_resources]):
        url = res.get("url")
        if url:
            output_path = f"dags/data/ingestion/death_{i}.txt"
            download_file(url, output_path)
            downloaded_files.append(output_path)
    return downloaded_files

def load_death_files_to_redis(file_paths: List[str], redis_client):
    """Load death files into Redis."""
    # Simplified: store file content as a list in Redis
    for idx, file_path in enumerate(file_paths):
        with open(file_path, 'r') as f:
            content = f.read()
        redis_client.set(f"death_raw_{idx}", content)
    redis_client.set("imported_death_files", str(len(file_paths)))
    return len(file_paths)

def cleanse_death_data(redis_client, city_geo_path: str, sql_output_path: str):
    """Process death data and generate SQL."""
    # Simplified: read from Redis, join with city data, produce SQL
    imported_count = int(redis_client.get("imported_death_files") or 0)
    all_lines = []
    for i in range(imported_count):
        content = redis_client.get(f"death_raw_{i}")
        if content:
            all_lines.append(content.decode('utf-8'))
    # Dummy transformation: just create a simple insert statement
    os.makedirs(os.path.dirname(sql_output_path), exist_ok=True)
    with open(sql_output_path, 'w') as f:
        f.write("INSERT INTO deaths (record) VALUES ('processed death data');")
    return sql_output_path

def death_emptiness_check(sql_path: str):
    """Check if SQL file has content."""
    with open(sql_path, 'r') as f:
        content = f.read().strip()
    return len(content) > 0

def clean_tmp_death_files(redis_client, sql_path: str):
    """Clean temporary death artifacts."""
    imported_count = int(redis_client.get("imported_death_files") or 0)
    for i in range(imported_count):
        redis_client.delete(f"death_raw_{i}")
    redis_client.delete("imported_death_files")
    if os.path.exists(sql_path):
        os.remove(sql_path)

def import_nuclear_clean_data(input_path: str, output_path: str):
    """Clean nuclear plant data."""
    df = pd.read_csv(input_path)
    # Dummy cleaning: just copy
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    return output_path

def import_thermal_clean_data(input_path: str, output_path: str):
    """Clean thermal plant data."""
    df = pd.read_csv(input_path)
    # Dummy cleaning: just copy
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    return output_path

def create_plant_persist_sql_query(thermal_path: str, nuclear_path: str, sql_output_path: str):
    """Generate SQL insertion for plant data."""
    thermal_df = pd.read_csv(thermal_path)
    nuclear_df = pd.read_csv(nuclear_path)
    # Dummy SQL generation
    os.makedirs(os.path.dirname(sql_output_path), exist_ok=True)
    with open(sql_output_path, 'w') as f:
        f.write("INSERT INTO power_plants (type, data) VALUES ('thermal', 'dummy'), ('nuclear', 'dummy');")
    return sql_output_path

# --- Ingestion Pipeline Graph ---

@op(out={"city_geo": Out(), "nuclear_json": Out(), "death_resources_list": Out(), "thermal_json": Out()})
def ingestion_start(context):
    """Start ingestion stage."""
    context.log.info("Starting ingestion pipeline")
    return {"city_geo": None, "nuclear_json": None, "death_resources_list": None, "thermal_json": None}

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_city_code_geo(context, _):
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    download_file(url, output_path)
    context.log.info(f"Downloaded city geo data to {output_path}")
    return output_path

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_nuclear_json(context, _):
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    download_file(url, output_path)
    context.log.info(f"Downloaded nuclear JSON to {output_path}")
    return output_path

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_nuclear_data(context, nuclear_json_path):
    """Extract nuclear plant CSV data from metadata."""
    output_path = "dags/data/ingestion/nuclear.csv"
    extract_csv_from_json(nuclear_json_path, output_path)
    context.log.info(f"Extracted nuclear CSV to {output_path}")
    return output_path

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_death_resource_list(context, _):
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    download_file(url, output_path)
    context.log.info(f"Downloaded death resource list to {output_path}")
    return output_path

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_death_resources(context, death_resources_list_path):
    """Download death-data files from the resource list."""
    downloaded_files = download_death_resources(death_resources_list_path, max_resources=5)
    context.log.info(f"Downloaded {len(downloaded_files)} death files")
    return downloaded_files

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_thermal_json(context, _):
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    download_file(url, output_path)
    context.log.info(f"Downloaded thermal JSON to {output_path}")
    return output_path

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_thermal_data(context, thermal_json_path):
    """Extract thermal plant CSV data from metadata."""
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    extract_csv_from_json(thermal_json_path, output_path)
    context.log.info(f"Extracted thermal CSV to {output_path}")
    return output_path

@op(ins={"nuclear_data": In(), "death_resources": In(), "thermal_data": In(), "city_geo": In()})
def ingestion_end(context, nuclear_data, death_resources, thermal_data, city_geo):
    """End ingestion stage."""
    context.log.info("Ingestion pipeline completed")
    return {
        "nuclear_data": nuclear_data,
        "death_resources": death_resources,
        "thermal_data": thermal_data,
        "city_geo": city_geo,
    }

@graph
def ingestion_pipeline():
    """Ingestion stage subgraph."""
    start_outputs = ingestion_start()
    city_geo = get_city_code_geo(start_outputs["city_geo"])
    nuclear_json = get_nuclear_json(start_outputs["nuclear_json"])
    death_resources_list = get_death_resource_list(start_outputs["death_resources_list"])
    thermal_json = get_thermal_json(start_outputs["thermal_json"])
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_resources_list)
    thermal_data = get_thermal_data(thermal_json)
    return ingestion_end(nuclear_data, death_resources, thermal_data, city_geo)

# --- Staging Pipeline Graph ---

@op(out={"nuclear_data": Out(), "thermal_data": Out(), "death_resources": Out(), "city_geo": Out()})
def staging_start(context, ingestion_results):
    """Start staging stage."""
    context.log.info("Starting staging pipeline")
    return {
        "nuclear_data": ingestion_results["nuclear_data"],
        "thermal_data": ingestion_results["thermal_data"],
        "death_resources": ingestion_results["death_resources"],
        "city_geo": ingestion_results["city_geo"],
    }

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def import_nuclear_clean_data_op(context, nuclear_data):
    """Clean and transform nuclear plant data."""
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    result_path = import_nuclear_clean_data(nuclear_data, output_path)
    context.log.info(f"Cleaned nuclear data to {result_path}")
    return result_path

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def import_thermal_clean_data_op(context, thermal_data):
    """Clean and transform thermal plant data."""
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    result_path = import_thermal_clean_data(thermal_data, output_path)
    context.log.info(f"Cleaned thermal data to {result_path}")
    return result_path

@op(required_resource_keys={"postgres"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def create_power_plants_table(context):
    """Create the power plants table."""
    sql_path = "dags/sql/create_power_plant_table.sql"
    # Dummy SQL execution
    context.log.info(f"Executing SQL from {sql_path}")
    # In a real implementation, use postgres resource to run SQL
    return "power_plants_table_created"

@op(required_resource_keys={"postgres"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def create_death_table(context):
    """Create the deaths table."""
    sql_path = "dags/sql/create_death_table.sql"
    # Dummy SQL execution
    context.log.info(f"Executing SQL from {sql_path}")
    return "death_table_created"

@op(required_resource_keys={"redis", "filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def load_data_from_ingestion(context, death_resources):
    """Load death-data files and track imports in Redis."""
    redis_client = context.resources.redis
    count = load_death_files_to_redis(death_resources, redis_client)
    context.log.info(f"Loaded {count} death files into Redis")
    return count

@op(required_resource_keys={"redis", "filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def cleanse_death_data_op(context, load_count, city_geo):
    """Process raw death data and generate SQL insertion statements."""
    redis_client = context.resources.redis
    sql_output_path = "dags/sql/tmp/death_insert.sql"
    result_path = cleanse_death_data(redis_client, city_geo, sql_output_path)
    context.log.info(f"Generated death SQL at {result_path}")
    return result_path

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def death_emptiness_check_op(context, death_sql_path):
    """Decide whether death-data persistence should proceed."""
    should_proceed = death_emptiness_check(death_sql_path)
    context.log.info(f"Death emptiness check: should_proceed={should_proceed}")
    return should_proceed

@op(required_resource_keys={"postgres"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def store_deaths_in_postgres(context, death_sql_path):
    """Insert death data into PostgreSQL."""
    context.log.info(f"Executing death SQL from {death_sql_path}")
    # Dummy execution
    return "deaths_stored"

@op(required_resource_keys={"redis", "filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def clean_tmp_death_files_op(context, death_sql_path):
    """Clean temporary death-data artifacts."""
    redis_client = context.resources.redis
    clean_tmp_death_files(redis_client, death_sql_path)
    context.log.info("Cleaned temporary death files")
    return "cleaned"

@op(required_resource_keys={"filesystem"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def create_plant_persist_sql_query_op(context, thermal_clean, nuclear_clean):
    """Generate SQL insertion statements for plant data."""
    sql_output_path = "dags/sql/tmp/plant_insert.sql"
    result_path = create_plant_persist_sql_query(thermal_clean, nuclear_clean, sql_output_path)
    context.log.info(f"Generated plant SQL at {result_path}")
    return result_path

@op(required_resource_keys={"postgres"}, retry_policy=RetryPolicy(max_retries=1, delay=10))
def store_plants_in_postgres(context, plant_sql_path):
    """Insert plant data into PostgreSQL."""
    context.log.info(f"Executing plant SQL from {plant_sql_path}")
    # Dummy execution
    return "plants_stored"

@op(ins={"death_branch_result": In(), "plants_result": In(), "cleanup_result": In()})
def staging_end(context, death_branch_result, plants_result, cleanup_result):
    """End staging stage."""
    context.log.info("Staging pipeline completed")
    return {"death_branch_result": death_branch_result, "plants_result": plants_result, "cleanup_result": cleanup_result}

@graph
def staging_pipeline(ingestion_results):
    """Staging stage subgraph."""
    start_outputs = staging_start(ingestion_results)
    nuclear_clean = import_nuclear_clean_data_op(start_outputs["nuclear_data"])
    thermal_clean = import_thermal_clean_data_op(start_outputs["thermal_data"])
    create_power_plants_table()
    death_table_created = create_death_table()
    load_count = load_data_from_ingestion(start_outputs["death_resources"])
    death_sql_path = cleanse_death_data_op(load_count, start_outputs["city_geo"])
    should_proceed = death_emptiness_check_op(death_sql_path)
    # Conditional branch: if should_proceed is True, run store_deaths_in_postgres and clean_tmp_death_files_op
    death_stored = store_deaths_in_postgres(death_sql_path)
    cleanup_result = clean_tmp_death_files_op(death_sql_path)
    # If should_proceed is False, skip those ops (simplified: they still run but could be conditional in real Dagster)
    plant_sql_path = create_plant_persist_sql_query_op(thermal_clean, nuclear_clean)
    plants_result = store_plants_in_postgres(plant_sql_path)
    return staging_end(should_proceed, plants_result, cleanup_result)

# --- Top-level Job ---

@op(out={"ingestion_results": Out()})
def start_global(context):
    """Start the top-level pipeline."""
    context.log.info("Starting global pipeline")
    return {"ingestion_results": None}

@op(ins={"staging_results": In()})
def end_global(context, staging_results):
    """Mark completion of the top-level pipeline."""
    context.log.info("Global pipeline completed")
    return staging_results

@job(
    resource_defs={
        "filesystem": dagster.ResourceDefinition.hardcoded_resource({"base_path": "."}),
        "postgres": postgres_resource,
        "redis": redis_resource,
    },
    config={
        "resources": {
            "postgres": {
                "config": {
                    "host": "localhost",
                    "port": 5432,
                    "database": "postgres",
                    "user": "postgres",
                    "password": "",
                }
            },
            "redis": {"config": {"host": "localhost", "port": 6379}},
        }
    },
)
def global_dag():
    """Main job."""
    start_output = start_global()
    ingestion_results = ingestion_pipeline()
    staging_results = staging_pipeline(ingestion_results)
    end_global(staging_results)

if __name__ == "__main__":
    result = global_dag.execute_in_process()
    print(f"Job finished with result: {result}")