import subprocess
import json
import os
from dagster import op, graph, job, resource, Field, String, Out, In, Output, AssetMaterialization, AssetKey, MetadataValue, RetryPolicy
import psycopg2
import redis

# Resource definitions
@resource(config_schema={
    "host": Field(String, default_value="localhost"),
    "port": Field(String, default_value="5432"),
    "database": Field(String, default_value="postgres"),
    "user": Field(String, default_value="postgres"),
    "password": Field(String, default_value="")
})
def postgres_resource(context):
    conn = psycopg2.connect(
        host=context.resource_config["host"],
        port=context.resource_config["port"],
        database=context.resource_config["database"],
        user=context.resource_config["user"],
        password=context.resource_config["password"]
    )
    return conn

@resource(config_schema={
    "host": Field(String, default_value="localhost"),
    "port": Field(String, default_value="6379")
})
def redis_resource(context):
    return redis.Redis(
        host=context.resource_config["host"],
        port=context.resource_config["port"]
    )

# Retry policy
retry_policy = RetryPolicy(max_retries=1, delay=10)

# Top-level ops
@op(retry_policy=retry_policy)
def start_global(context) -> str:
    context.log.info("Starting global pipeline")
    return "global_start_token"

@op(retry_policy=retry_policy)
def end_global(context, staging_token: str):
    context.log.info(f"Global pipeline completed with token: {staging_token}")

# Ingestion pipeline ops
@op(retry_policy=retry_policy)
def ingestion_start(context, start_token: str) -> str:
    context.log.info("Starting ingestion stage")
    return "ingestion_start_token"

@op(retry_policy=retry_policy)
def get_city_code_geo(context, start_token: str) -> str:
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_file = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    context.log.info(f"Downloading city geo data from {url} to {output_file}")
    subprocess.run(["curl", "-sSfL", "-o", output_file, url], check=True)
    return output_file

@op(retry_policy=retry_policy)
def get_nuclear_json(context, start_token: str) -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_file = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    context.log.info(f"Downloading nuclear metadata from {url} to {output_file}")
    subprocess.run(["curl", "-sSfL", "-o", output_file, url], check=True)
    return output_file

@op(retry_policy=retry_policy)
def get_nuclear_data(context, nuclear_json_path: str) -> str:
    output_file = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    context.log.info(f"Extracting nuclear data from {nuclear_json_path} to {output_file}")
    with open(nuclear_json_path, 'r') as f:
        data = json.load(f)
    # Extract CSV URL from metadata (simplified - actual logic would parse resources)
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource['url']
            break
    if csv_url:
        subprocess.run(["curl", "-sSfL", "-o", output_file, csv_url], check=True)
    else:
        # Create dummy file if no CSV found
        with open(output_file, 'w') as f:
            f.write("col1,col2\nval1,val2\n")
    return output_file

@op(retry_policy=retry_policy)
def get_death_resource_list(context, start_token: str) -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_file = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    context.log.info(f"Fetching death resource list from {url} to {output_file}")
    subprocess.run(["curl", "-sSfL", "-o", output_file, url], check=True)
    return output_file

@op(retry_policy=retry_policy)
def get_death_resources(context, death_resources_path: str) -> list:
    output_dir = "dags/data/ingestion"
    os.makedirs(output_dir, exist_ok=True)
    context.log.info(f"Downloading death resources from {death_resources_path}")
    with open(death_resources_path, 'r') as f:
        data = json.load(f)
    downloaded_files = []
    resources = data.get('resources', [])[:5]  # max_resource=5
    for i, resource in enumerate(resources):
        if resource.get('format', '').lower() in ['txt', 'csv']:
            url = resource['url']
            output_file = os.path.join(output_dir, f"death_{i}.txt")
            subprocess.run(["curl", "-sSfL", "-o", output_file, url], check=True)
            downloaded_files.append(output_file)
    return downloaded_files

@op(retry_policy=retry_policy)
def get_thermal_json(context, start_token: str) -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_file = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    context.log.info(f"Downloading thermal metadata from {url} to {output_file}")
    subprocess.run(["curl", "-sSfL", "-o", output_file, url], check=True)
    return output_file

@op(retry_policy=retry_policy)
def get_thermal_data(context, thermal_json_path: str) -> str:
    output_file = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    context.log.info(f"Extracting thermal data from {thermal_json_path} to {output_file}")
    with open(thermal_json_path, 'r') as f:
        data = json.load(f)
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource['url']
            break
    if csv_url:
        subprocess.run(["curl", "-sSfL", "-o", output_file, csv_url], check=True)
    else:
        with open(output_file, 'w') as f:
            f.write("col1,col2\nval1,val2\n")
    return output_file

@op(retry_policy=retry_policy)
def ingestion_end(context, city_file: str, nuclear_data: str, death_files: list, thermal_data: str):
    context.log.info("Ingestion stage completed")
    context.log.info(f"City file: {city_file}")
    context.log.info(f"Nuclear data: {nuclear_data}")
    context.log.info(f"Death files: {death_files}")
    context.log.info(f"Thermal data: {thermal_data}")
    return "ingestion_end_token"

# Ingestion pipeline graph
@graph
def ingestion_pipeline(start_token: str):
    start = ingestion_start(start_token)
    city_file = get_city_code_geo(start)
    nuclear_json = get_nuclear_json(start)
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resource_list(start)
    death_files = get_death_resources(death_resources)
    thermal_json = get_thermal_json(start)
    thermal_data = get_thermal_data(thermal_json)
    ingestion_end(city_file, nuclear_data, death_files, thermal_data)

# Staging pipeline ops
@op(retry_policy=retry_policy)
def staging_start(context, ingestion_token: str) -> str:
    context.log.info("Starting staging stage")
    return "staging_start_token"

@op(retry_policy=retry_policy)
def import_nuclear_clean_data(context, nuclear_csv: str) -> str:
    output_file = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    context.log.info(f"Cleaning nuclear data from {nuclear_csv} to {output_file}")
    # Simplified cleaning - just copy with header normalization
    with open(nuclear_csv, 'r') as infile, open(output_file, 'w') as outfile:
        header = infile.readline().strip().lower().replace(' ', '_')
        outfile.write(header + '\n')
        for line in infile:
            outfile.write(line)
    return output_file

@op(retry_policy=retry_policy)
def import_thermal_clean_data(context, thermal_csv: str) -> str:
    output_file = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    context.log.info(f"Cleaning thermal data from {thermal_csv} to {output_file}")
    with open(thermal_csv, 'r') as infile, open(output_file, 'w') as outfile:
        header = infile.readline().strip().lower().replace(' ', '_')
        outfile.write(header + '\n')
        for line in infile:
            outfile.write(line)
    return output_file

@op(required_resource_keys={"postgres"}, retry_policy=retry_policy)
def create_power_plants_table(context):
    sql_path = "dags/sql/create_power_plant_table.sql"
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    # Create SQL file if it doesn't exist
    if not os.path.exists(sql_path):
        with open(sql_path, 'w') as f:
            f.write("""
                CREATE TABLE IF NOT EXISTS power_plants (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255),
                    type VARCHAR(50),
                    capacity FLOAT,
                    country VARCHAR(100)
                );
            """)
    with open(sql_path, 'r') as f:
        sql = f.read()
    conn = context.resources.postgres
    with conn.cursor() as cursor:
        cursor.execute(sql)
        conn.commit()
    context.log.info("Created power_plants table")

@op(required_resource_keys={"postgres"}, retry_policy=retry_policy)
def create_death_table(context):
    sql_path = "dags/sql/create_death_table.sql"
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    if not os.path.exists(sql_path):
        with open(sql_path, 'w') as f:
            f.write("""
                CREATE TABLE IF NOT EXISTS deaths (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255),
                    date DATE,
                    age INT,
                    city_code VARCHAR(20)
                );
            """)
    with open(sql_path, 'r') as f: