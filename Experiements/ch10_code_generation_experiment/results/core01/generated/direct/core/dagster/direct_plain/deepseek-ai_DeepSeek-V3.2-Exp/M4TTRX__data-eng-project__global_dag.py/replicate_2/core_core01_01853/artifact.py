import os
import json
import subprocess
import requests
import pandas as pd
from typing import List, Dict, Any
from dagster import op, job, In, Out, Nothing, OpExecutionContext, RetryPolicy
from dagster_postgres import postgres_resource
import redis

# Resource definitions
@dagster.resource(config_schema={"host": str, "port": int, "db": int})
def redis_resource(context):
    return redis.Redis(
        host=context.resource_config["host"],
        port=context.resource_config["port"],
        db=context.resource_config["db"],
        decode_responses=True
    )

# Retry policy
retry_policy = RetryPolicy(max_retries=1, delay=10)

# Helper functions
def download_file(url: str, output_path: str):
    """Download file from URL"""
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'wb') as f:
        f.write(response.content)

def extract_csv_from_json(json_path: str, output_path: str, resource_key: str = "resources"):
    """Extract CSV URL from JSON metadata and download it"""
    with open(json_path, 'r') as f:
        data = json.load(f)
    
    # Find CSV resource
    csv_url = None
    for resource in data.get(resource_key, []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if not csv_url:
        raise ValueError(f"No CSV resource found in {json_path}")
    
    download_file(csv_url, output_path)

def download_death_resources(resource_list_path: str, max_resources: int = 5):
    """Download death data files from resource list"""
    with open(resource_list_path, 'r') as f:
        data = json.load(f)
    
    downloaded_files = []
    resources = data.get("resources", [])[:max_resources]
    
    for i, resource in enumerate(resources):
        url = resource.get("url")
        if url:
            output_path = f"dags/data/ingestion/death_{i:03d}.txt"
            download_file(url, output_path)
            downloaded_files.append(output_path)
    
    return downloaded_files

def clean_nuclear_data(input_path: str, output_path: str):
    """Clean nuclear plant data"""
    df = pd.read_csv(input_path)
    # Basic cleaning - remove duplicates, handle missing values
    df = df.drop_duplicates()
    df = df.fillna({"capacity": 0})
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)

def clean_thermal_data(input_path: str, output_path: str):
    """Clean thermal plant data"""
    df = pd.read_csv(input_path)
    # Basic cleaning
    df = df.drop_duplicates()
    df = df.fillna({"capacity": 0})
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)

def load_death_data_to_redis(context: OpExecutionContext, death_files: List[str]):
    """Load death data files to Redis"""
    redis_client = context.resources.redis
    
    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
        
        # Store in Redis with file name as key
        file_name = os.path.basename(file_path)
        redis_client.set(f"death_raw:{file_name}", content)
    
    # Track imported files
    redis_client.set("imported_death_files", json.dumps([os.path.basename(f) for f in death_files]))
    
    return len(death_files)

def cleanse_death_data(context: OpExecutionContext, city_geo_path: str):
    """Process death data and generate SQL insert statements"""
    redis_client = context.resources.redis
    
    # Get list of imported files
    imported_files = json.loads(redis_client.get("imported_death_files") or "[]")
    
    # Load city geographic data
    city_df = pd.read_csv(city_geo_path)
    
    all_records = []
    
    for file_name in imported_files:
        content = redis_client.get(f"death_raw:{file_name}")
        if content:
            # Parse death records (simplified)
            lines = content.strip().split('\n')
            for line in lines:
                if line.strip():
                    # Simplified parsing - actual implementation would parse specific format
                    parts = line.split(',')
                    if len(parts) >= 3:
                        record = {
                            "city_code": parts[0],
                            "date": parts[1],
                            "count": int(parts[2]) if parts[2].isdigit() else 0
                        }
                        all_records.append(record)
    
    # Generate SQL insert statements
    sql_lines = []
    sql_lines.append("INSERT INTO deaths (city_code, date, count) VALUES")
    
    for i, record in enumerate(all_records):
        sql_line = f"  ('{record['city_code']}', '{record['date']}', {record['count']})"
        if i < len(all_records) - 1:
            sql_line += ","
        sql_lines.append(sql_line)
    
    sql_lines.append(";")
    
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_lines))
    
    return output_path, len(all_records)

def check_death_data_empty(sql_file_path: str):
    """Check if death data SQL file is empty (no records)"""
    with open(sql_file_path, 'r') as f:
        content = f.read()
    
    # Check if there are actual INSERT statements with values
    lines = content.strip().split('\n')
    has_data = any('VALUES' in line and '(' in line for line in lines)
    
    return not has_data

def clean_tmp_death_files(context: OpExecutionContext, sql_file_path: str):
    """Clean temporary death data artifacts"""
    redis_client = context.resources.redis
    
    # Remove Redis keys
    imported_files = json.loads(redis_client.get("imported_death_files") or "[]")
    for file_name in imported_files:
        redis_client.delete(f"death_raw:{file_name}")
    redis_client.delete("imported_death_files")
    
    # Remove SQL file if it exists
    if os.path.exists(sql_file_path):
        os.remove(sql_file_path)
    
    return True

def create_plant_insert_sql(thermal_path: str, nuclear_path: str):
    """Generate SQL insert statements for plant data"""
    thermal_df = pd.read_csv(thermal_path)
    nuclear_df = pd.read_csv(nuclear_path)
    
    # Combine data
    all_plants = []
    
    for _, row in thermal_df.iterrows():
        plant = {
            "name": row.get("name", ""),
            "type": "thermal",
            "capacity": row.get("capacity", 0),
            "location": row.get("location", "")
        }
        all_plants.append(plant)
    
    for _, row in nuclear_df.iterrows():
        plant = {
            "name": row.get("name", ""),
            "type": "nuclear",
            "capacity": row.get("capacity", 0),
            "location": row.get("location", "")
        }
        all_plants.append(plant)
    
    # Generate SQL
    sql_lines = []
    sql_lines.append("INSERT INTO power_plants (name, type, capacity, location) VALUES")
    
    for i, plant in enumerate(all_plants):
        sql_line = f"  ('{plant['name']}', '{plant['type']}', {plant['capacity']}, '{plant['location']}')"
        if i < len(all_plants) - 1:
            sql_line += ","
        sql_lines.append(sql_line)
    
    sql_lines.append(";")
    
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_lines))
    
    return output_path

# Ops for ingestion pipeline
@op(out=Out(Nothing))
def start_global():
    """Start the top-level pipeline"""
    print("Starting global pipeline")

@op(out=Out(Nothing))
def end_global():
    """End the top-level pipeline"""
    print("Global pipeline completed")

@op(tags={"mechanism": "shell_command"}, retry_policy=retry_policy)
def get_city_code_geo():
    """Download city geographic location data"""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    download_file(url, output_path)
    return output_path

@op(tags={"mechanism": "shell_command"}, retry_policy=retry_policy)
def get_nuclear_json():
    """Download nuclear plant metadata"""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    download_file(url, output_path)
    return output_path

@op(tags={"mechanism": "python_callable"}, retry_policy=retry_policy)
def get_nuclear_data(nuclear_json_path: str):
    """Extract nuclear plant CSV data from metadata"""
    output_path = "dags/data/ingestion/nuclear.csv"
    extract_csv_from_json(nuclear_json_path, output_path)
    return output_path

@op(tags={"mechanism": "python_callable"}, retry_policy=retry_policy)
def get_death_resource_list():
    """Fetch the list of death-data resources"""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    download_file(url, output_path)
    return output_path

@op(tags={"mechanism": "python_callable"}, retry_policy=retry_policy)
def get_death_resources(resource_list_path: str):
    """Download death-data files from the resource list"""
    return download_death_resources(resource_list_path, max_resources=5)

@op(tags={"mechanism": "shell_command"}, retry_policy=retry_policy)
def get_thermal_json():
    """Download thermal plant metadata"""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    download_file(url, output_path)
    return output_path

@op(tags={"mechanism": "python_callable"}, retry_policy=retry_policy)
def get_thermal_data(thermal_json_path: str):
    """Extract thermal plant CSV data from metadata"""
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    extract_csv_from_json(thermal_json_path, output_path)
    return output_path

@op(out=Out(Nothing))
def ingestion_end():
    """End the ingestion stage"""
    print("Ingestion stage completed")

# Ops for staging pipeline
@op(out=Out(Nothing))
def staging_start():
    """Start the staging stage"""
    print("Starting staging stage")

@op(out=Out(Nothing))
def staging_end():
    """End the staging stage"""
    print("Staging stage completed")

@op(tags={"mechanism": "python_callable"}, retry_policy=retry_policy)
def import_nuclear_clean_data(nuclear_csv_path: str):
    """Clean and transform nuclear plant data"""
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    clean_nuclear_data(nuclear_csv_path, output_path)
    return output_path

@op(tags={"mechanism": "python_callable"}, retry_policy=retry_policy)
def import_thermal_clean_data(thermal_csv_path: str):
    """Clean and transform thermal plant data"""
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    clean_thermal_data(thermal_csv_path, output_path)
    return output_path

@op(tags={"mechanism": "sql_query"}, required_resource_keys={"postgres"}, retry_policy=retry_policy)
def create_power_plants_table(context: OpExecutionContext):
    """Create the power plants table"""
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
    context.resources.postgres.execute_query(sql)
    return "power_plants"

@op(tags={"mechanism": "sql_query"}, required_resource_keys={"postgres"}, retry_policy=retry_policy)
def create_death_table(context: OpExecutionContext):
    """Create the deaths table"""
    sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        city_code VARCHAR(10),
        date DATE,
        count INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    context.resources.postgres.execute_query(sql)
    return "deaths"

@op(tags={"mechanism": "python_callable"}, required_resource_keys={"redis"}, retry_policy=retry_policy)
def load_data_from_ingestion(context: OpExecutionContext, death_files: List[str]):
    """Load death-data files and track imports in Redis"""
    return load_death_data_to_redis(context, death_files)

@op(tags={"mechanism": "python_callable"}, required_resource_keys={"redis"}, retry_policy=retry_policy)
def cleanse_death_data_op(context: OpExecutionContext, city_geo_path: str):
    """Process raw death data and generate SQL insertion statements"""
    return cleanse_death_data(context, city_geo_path)

@op(tags={"mechanism": "python_callable"}, retry_policy=retry_policy)
def death_emptiness_check(sql_file_path: str):
    """Decide whether death-data persistence should proceed"""
    is_empty = check_death_data_empty(sql_file_path)
    return not is_empty  # Return True if we should proceed

@op(tags={"mechanism": "sql_query"}, required_resource_keys={"postgres"}, retry_policy=retry_policy)
def store_deaths_in_postgres(context: OpExecutionContext, sql_file_path: str):
    """Insert death data into PostgreSQL"""
    with open(sql_file_path, 'r') as f:
        sql = f.read()
    
    if sql.strip():
        context.resources.postgres.execute_query(sql)
    return "deaths"

@op(tags={"mechanism": "python_callable"}, required_resource_keys={"redis"}, retry_policy=retry_policy)
def clean_tmp_death_files_op(context: OpExecutionContext, sql_file_path: str):
    """Clean temporary death-data artifacts"""
    return clean_tmp_death_files(context, sql_file_path)

@op(tags={"mechanism": "python_callable"}, retry_policy=retry_policy)
def create_plant_persist_sql_query(thermal_clean_path: str, nuclear_clean_path: str):
    """Generate SQL insertion statements for plant data"""
    return create_plant_insert_sql(thermal_clean_path, nuclear_clean_path)

@op(tags={"mechanism": "sql_query"}, required_resource_keys={"postgres"}, retry_policy=retry_policy)
def store_plants_in_postgres(context: OpExecutionContext, sql_file_path: str):
    """Insert plant data into PostgreSQL"""
    with open(sql_file_path, 'r') as f:
        sql = f.read()
    
    context.resources.postgres.execute_query(sql)
    return "power_plants"

# Define ingestion pipeline as a subgraph
@job
def ingestion_pipeline():
    """Ingestion stage subgraph"""
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_resource_list = get_death_resource_list()
    thermal_json = get_thermal_json()
    
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_resource_list)
    thermal_data = get_thermal_data(thermal_json)
    
    # All ingestion tasks must complete before ending
    ingestion_end.alias("ingestion_pipeline.end")([nuclear_data, death_resources, thermal_data, city_geo])

# Define staging pipeline as a subgraph
@job
def staging_pipeline():
    """Staging stage subgraph"""
    # Start marker
    staging_start()
    
    # Parallel data cleaning
    nuclear_clean = import_nuclear_clean_data()
    thermal_clean = import_thermal_clean_data()
    
    # Table creation
    power_plants_table = create_power_plants_table()
    death_table = create_death_table()
    
    # Death data processing pipeline
    death_files = load_data_from_ingestion()
    cleanse_result = cleanse_death_data_op(death_files)
    should_proceed = death_emptiness_check(cleanse_result)
    
    # Conditional branch
    store_deaths = store_deaths_in_postgres(cleanse_result).alias("store_deaths_in_postgres")
    clean_tmp = clean_tmp_death_files_op(cleanse_result).alias("clean_tmp_death_files")
    
    # Plant data processing
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    store_plants = store_plants_in_postgres(plant_sql)
    
    # Define dependencies
    thermal_clean.set_upstream(nuclear_clean)
    power_plants_table.set_upstream(thermal_clean)
    death_table.set_upstream(power_plants_table)
    death_files.set_upstream(death_table)
    cleanse_result.set_upstream(death_files)
    should_proceed.set_upstream(cleanse_result)
    
    # Conditional execution
    store_deaths.set_upstream(should_proceed)
    clean_tmp.set_upstream(store_deaths)
    
    # Plant processing dependencies
    plant_sql.set_upstream(power_plants_table)
    store_plants.set_upstream(plant_sql)
    
    # End marker depends on both branches
    staging_end.alias("staging_pipeline.staging_end")([clean_tmp, store_plants])

# Main global pipeline
@job(
    resource_defs={
        "postgres": postgres_resource.configured({
            "postgres_db": {"username": "postgres", "password": "postgres", "hostname": "localhost", "port": 5432, "db_name": "postgres"}
        }),
        "redis": redis_resource.configured({
            "host": "localhost",
            "port": 6379,
            "db": 0
        })
    }
)
def global_dag():
    """Main global pipeline connecting ingestion and staging stages"""
    start_global()
    
    # Run ingestion pipeline
    ingestion_result = ingestion_pipeline()
    
    # Run staging pipeline after ingestion
    staging_result = staging_pipeline()
    
    # Connect pipelines
    staging_result.set_upstream(ingestion_result)
    
    end_global().set_upstream(staging_result)

if __name__ == "__main__":
    # Create necessary directories
    os.makedirs("dags/data/ingestion", exist_ok=True)
    os.makedirs("dags/data/staging", exist_ok=True)
    os.makedirs("dags/sql/tmp", exist_ok=True)
    
    # Execute the pipeline
    result = global_dag.execute_in_process()
    print(f"Pipeline execution completed: {result.success}")