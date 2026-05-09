"""
Government Data Integration Pipeline - Dagster Job Module
Pipeline ID: M4TTRX__data-eng-project__global_dag.py
"""

import os
import json
import subprocess
import glob
from typing import List, Dict, Any, Optional, Tuple
from dagster import (
    op,
    job,
    graph,
    OpExecutionContext,
    DynamicOut,
    DynamicOutput,
    Output,
    In,
    Out,
    Nothing,
    Config,
    ResourceDefinition,
    Definitions,
    RetryPolicy,
)

# Configuration
class PipelineConfig(Config):
    data_dir: str = "dags/data"
    sql_dir: str = "dags/sql"
    max_death_resources: int = 5
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "postgres"
    postgres_user: str = "postgres"
    postgres_password: str = "postgres"
    redis_host: str = "localhost"
    redis_port: int = 6379


# Minimal resource stubs
def get_postgres_connection(config: PipelineConfig):
    """Create PostgreSQL connection - minimal stub."""
    import psycopg2
    return psycopg2.connect(
        host=config.postgres_host,
        port=config.postgres_port,
        database=config.postgres_db,
        user=config.postgres_user,
        password=config.postgres_password,
    )


def get_redis_connection(config: PipelineConfig):
    """Create Redis connection - minimal stub."""
    import redis
    return redis.Redis(
        host=config.redis_host,
        port=config.redis_port,
        decode_responses=True,
    )


# =============================================================================
# TOP-LEVEL OPS
# =============================================================================

@op(
    description="Start the top-level pipeline",
    out={"start_token": Out(Nothing())},
)
def start_global(context: OpExecutionContext) -> None:
    context.log.info("Starting global pipeline execution")


@op(
    description="Mark completion of the top-level pipeline",
    ins={"end_token": In(Nothing())},
)
def end_global(context: OpExecutionContext) -> None:
    context.log.info("Global pipeline execution completed")


# =============================================================================
# INGESTION PIPELINE OPS
# =============================================================================

@op(
    description="Start the ingestion stage",
    out={"start_token": Out(Nothing())},
)
def ingestion_start(context: OpExecutionContext) -> None:
    context.log.info("Starting ingestion pipeline stage")


@op(
    description="End the ingestion stage",
    ins={
        "nuclear_done": In(Nothing()),
        "death_done": In(Nothing()),
        "thermal_done": In(Nothing()),
        "geo_done": In(Nothing()),
    },
    out={"end_token": Out(Nothing())},
)
def ingestion_end(
    context: OpExecutionContext,
    nuclear_done: None,
    death_done: None,
    thermal_done: None,
    geo_done: None,
) -> None:
    context.log.info("Ingestion pipeline stage completed")


@op(
    description="Download city geographic location data",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_city_code_geo(context: OpExecutionContext, config: PipelineConfig) -> str:
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = os.path.join(config.data_dir, "ingestion", "city_geo_loc.csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info(f"Downloading city geo data from {url}")
    result = subprocess.run(
        ["curl", "-s", "-o", output_path, url],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise Exception(f"Failed to download city geo data: {result.stderr}")
    
    context.log.info(f"City geo data saved to {output_path}")
    return output_path


@op(
    description="Download nuclear plant metadata",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_nuclear_json(context: OpExecutionContext, config: PipelineConfig) -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = os.path.join(config.data_dir, "ingestion", "nuclear_plants.json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info(f"Downloading nuclear metadata from {url}")
    result = subprocess.run(
        ["curl", "-s", "-o", output_path, url],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise Exception(f"Failed to download nuclear metadata: {result.stderr}")
    
    context.log.info(f"Nuclear metadata saved to {output_path}")
    return output_path


@op(
    description="Download thermal plant metadata",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_thermal_json(context: OpExecutionContext, config: PipelineConfig) -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = os.path.join(config.data_dir, "ingestion", "thermal_plants.json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info(f"Downloading thermal metadata from {url}")
    result = subprocess.run(
        ["curl", "-s", "-o", output_path, url],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise Exception(f"Failed to download thermal metadata: {result.stderr}")
    
    context.log.info(f"Thermal metadata saved to {output_path}")
    return output_path


@op(
    description="Fetch the list of death-data resources",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_death_resource_list(context: OpExecutionContext, config: PipelineConfig) -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = os.path.join(config.data_dir, "ingestion", "death_resources.json")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info(f"Fetching death resource list from {url}")
    import requests
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(response.json(), f, indent=2)
    
    context.log.info(f"Death resource list saved to {output_path}")
    return output_path


@op(
    description="Extract nuclear plant CSV data from metadata",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_nuclear_data(
    context: OpExecutionContext,
    config: PipelineConfig,
    nuclear_json_path: str,
) -> str:
    output_path = os.path.join(config.data_dir, "ingestion", "nuclear.csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info(f"Extracting nuclear data from {nuclear_json_path}")
    with open(nuclear_json_path, "r", encoding="utf-8") as f:
        metadata = json.load(f)
    
    # Find CSV resource URL from metadata
    csv_url = None
    resources = metadata.get("resources", [])
    for resource in resources:
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if not csv_url:
        raise Exception("No CSV resource found in nuclear metadata")
    
    import requests
    response = requests.get(csv_url, timeout=60)
    response.raise_for_status()
    
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(response.text)
    
    context.log.info(f"Nuclear data saved to {output_path}")
    return output_path


@op(
    description="Download death-data files from the resource list",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_death_resources(
    context: OpExecutionContext,
    config: PipelineConfig,
    death_resources_path: str,
) -> List[str]:
    ingestion_dir = os.path.join(config.data_dir, "ingestion")
    os.makedirs(ingestion_dir, exist_ok=True)
    
    context.log.info(f"Processing death resources from {death_resources_path}")
    with open(death_resources_path, "r", encoding="utf-8") as f:
        resources_data = json.load(f)
    
    resources = resources_data.get("resources", [])[:config.max_death_resources]
    downloaded_files = []
    
    import requests
    for idx, resource in enumerate(resources):
        url = resource.get("url")
        if not url:
            continue
        
        output_path = os.path.join(ingestion_dir, f"death_{idx}.txt")
        context.log.info(f"Downloading death resource {idx} from {url}")
        
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        
        with open(output_path, "w", encoding="utf-8") as f:
            f.write(response.text)
        
        downloaded_files.append(output_path)
    
    context.log.info(f"Downloaded {len(downloaded_files)} death resource files")
    return downloaded_files


@op(
    description="Extract thermal plant CSV data from metadata",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_thermal_data(
    context: OpExecutionContext,
    config: PipelineConfig,
    thermal_json_path: str,
) -> str:
    output_path = os.path.join(config.data_dir, "ingestion", "thermal_plants_.csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info(f"Extracting thermal data from {thermal_json_path}")
    with open(thermal_json_path, "r", encoding="utf-8") as f:
        metadata = json.load(f)
    
    # Find CSV resource URL from metadata
    csv_url = None
    resources = metadata.get("resources", [])
    for resource in resources:
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if not csv_url:
        raise Exception("No CSV resource found in thermal metadata")
    
    import requests
    response = requests.get(csv_url, timeout=60)
    response.raise_for_status()
    
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(response.text)
    
    context.log.info(f"Thermal data saved to {output_path}")
    return output_path


# =============================================================================
# STAGING PIPELINE OPS
# =============================================================================

@op(
    description="Start the staging stage",
    out={"start_token": Out(Nothing())},
)
def staging_start(context: OpExecutionContext) -> None:
    context.log.info("Starting staging pipeline stage")


@op(
    description="End the staging stage",
    ins={"plants_done": In(Nothing()), "death_done": In(Nothing())},
)
def staging_end(
    context: OpExecutionContext,
    plants_done: None,
    death_done: None,
) -> None:
    context.log.info("Staging pipeline stage completed")


@op(
    description="Clean and transform nuclear plant data",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def import_nuclear_clean_data(
    context: OpExecutionContext,
    config: PipelineConfig,
) -> str:
    input_path = os.path.join(config.data_dir, "ingestion", "nuclear.csv")
    output_path = os.path.join(config.data_dir, "staging", "nuclear_clean_datas.csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info(f"Cleaning nuclear data from {input_path}")
    
    # Minimal data cleaning - read CSV and write cleaned version
    import csv
    with open(input_path, "r", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        rows = [row for row in reader if any(row.values())]
    
    with open(output_path, "w", encoding="utf-8", newline="") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    
    context.log.info(f"Clean nuclear data saved to {output_path}")
    return output_path


@op(
    description="Clean and transform thermal plant data",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def import_thermal_clean_data(
    context: OpExecutionContext,
    config: PipelineConfig,
) -> str:
    input_path = os.path.join(config.data_dir, "ingestion", "thermal_plants_.csv")
    output_path = os.path.join(config.data_dir, "staging", "thermal_plants_clean.csv")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info(f"Cleaning thermal data from {input_path}")
    
    # Minimal data cleaning - read CSV and write cleaned version
    import csv
    with open(input_path, "r", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        rows = [row for row in reader if any(row.values())]
    
    with open(output_path, "w", encoding="utf-8", newline="") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    
    context.log.info(f"Clean thermal data saved to {output_path}")
    return output_path


@op(
    description="Create the power plants table",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def create_power_plants_table(
    context: OpExecutionContext,
    config: PipelineConfig,
) -> str:
    sql_path = os.path.join(config.sql_dir, "create_power_plant_table.sql")
    
    # Create SQL directory and file if not exists
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    
    # Default CREATE TABLE statement
    default_sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity_mw DECIMAL(10,2),
        location VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    if not os.path.exists(sql_path):
        with open(sql_path, "w") as f:
            f.write(default_sql.strip())
    
    context.log.info(f"Reading SQL from {sql_path}")
    with open(sql_path, "r") as f:
        sql_content = f.read()
    
    # Execute SQL
    conn = get_postgres_connection(config)
    try:
        cursor = conn.cursor()
        cursor.execute(sql_content)
        conn.commit()
        context.log.info("Power plants table created successfully")
    finally:
        conn.close()
    
    return "power_plants"


@op(
    description="Create the deaths table",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def create_death_table(
    context: OpExecutionContext,
    config: PipelineConfig,
) -> str:
    sql_path = os.path.join(config.sql_dir, "create_death_table.sql")
    
    # Create SQL directory and file if not exists
    os.makedirs(os.path.dirname(sql_path), exist_ok=True)
    
    # Default CREATE TABLE statement
    default_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        date_of_death DATE,
        location VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    if not os.path.exists(sql_path):
        with open(sql_path, "w") as f:
            f.write(default_sql.strip())
    
    context.log.info(f"Reading SQL from {sql_path}")
    with open(sql_path, "r") as f:
        sql_content = f.read()
    
    # Execute SQL
    conn = get_postgres_connection(config)
    try:
        cursor = conn.cursor()
        cursor.execute(sql_content)
        conn.commit()
        context.log.info("Deaths table created successfully")
    finally:
        conn.close()
    
    return "deaths"


@op(
    description="Load death-data files and track imports in Redis",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def load_data_from_ingestion(
    context: OpExecutionContext,
    config: PipelineConfig,
) -> Tuple[str, List[str]]:
    ingestion_dir = os.path.join(config.data_dir, "ingestion")
    death_files = glob.glob(os.path.join(ingestion_dir, "death_*.txt"))
    
    context.log.info(f"Found {len(death_files)} death files to load")
    
    # Connect to Redis
    r = get_redis_connection(config)
    
    # Load death data into Redis
    all_death_data = []
    imported_files = []
    
    for death_file in death_files:
        with open(death_file, "r", encoding="utf-8") as f:
            content = f.read()
        
        file_key = os.path.basename(death_file)
        r.hset("death_raw", file_key, content)
        imported_files.append(file_key)
        all_death_data.append(content)
    
    # Track imported files
    r.sadd("imported_death_files", *imported_files)
    
    context.log.info(f"Loaded {len(imported_files)} death files into Redis")
    return "death_raw", imported_files


@op(
    description="Process raw death data and generate SQL insertion statements",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def cleanse_death_data(
    context: OpExecutionContext,
    config: PipelineConfig,
    redis_key: str,
) -> str:
    city_geo_path = os.path.join(config.data_dir, "ingestion", "city_geo_loc.csv")
    output_path = os.path.join(config.sql_dir, "tmp", "death_insert.sql")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info("Cleansing death data and generating SQL")
    
    # Connect to Redis and get death data
    r = get_redis_connection(config)
    death_data = r.hgetall(redis_key)
    
    # Load city geo data for enrichment
    city_geo = {}
    if os.path.exists(city_geo_path):
        import csv
        with open(city_geo_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_geo[row.get("commune", "")] = row
    
    # Generate SQL insert statements
    sql_statements = []
    for file_key, content in death_data.items():
        # Parse content and generate INSERT statements
        lines = content.strip().split("\n")
        for line in lines[:100]:  # Limit for safety
            # Minimal parsing - adjust based on actual format
            parts = line.split(";")
            if len(parts) >= 2:
                name = parts[0].replace("'", "''")
                location = parts[1].replace("'", "''") if len(parts) > 1 else "Unknown"
                sql = f"INSERT INTO deaths (name, location) VALUES ('{name}', '{location}');"
                sql_statements.append(sql)
    
    with open(output_path, "w", encoding="utf-8") as f:
        f.write("\n".join(sql_statements))
    
    context.log.info(f"Generated {len(sql_statements)} SQL statements to {output_path}")
    return output_path


@op(
    description="Decide whether death-data persistence should proceed",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
    out={
        "proceed": Out(bool),
        "sql_path": Out(str),
    },
)
def death_emptiness_check(
    context: OpExecutionContext,
    config: PipelineConfig,
    sql_path: str,
) -> Tuple[bool, str]:
    context.log.info(f"Checking emptiness of {sql_path}")
    
    if not os.path.exists(sql_path):
        context.log.info("SQL file does not exist, skipping death persistence")
        return False, sql_path
    
    with open(sql_path, "r", encoding="utf-8") as f:
        content = f.read().strip()
    
    if not content:
        context.log.info("SQL file is empty, skipping death persistence")
        return False, sql_path
    
    sql_count = len([line for line in content.split("\n") if line.strip()])
    context.log.info(f"Found {sql_count} SQL statements")
    
    return sql_count > 0, sql_path


@op(
    description="Insert death data into PostgreSQL",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def store_deaths_in_postgres(
    context: OpExecutionContext,
    config: PipelineConfig,
    proceed: bool,
    sql_path: str,
) -> str:
    if not proceed:
        context.log.info("Skipping death data insertion (emptiness check failed)")
        return "deaths"
    
    context.log.info(f"Executing death SQL from {sql_path}")
    
    with open(sql_path, "r", encoding="utf-8") as f:
        sql_content = f.read()
    
    conn = get_postgres_connection(config)
    try:
        cursor = conn.cursor()
        # Execute each statement separately
        for statement in sql_content.split(";"):
            if statement.strip():
                cursor.execute(statement)
        conn.commit()
        context.log.info("Death data inserted successfully")
    finally:
        conn.close()
    
    return "deaths"


@op(
    description="Clean temporary death-data artifacts",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def clean_tmp_death_files(
    context: OpExecutionContext,
    config: PipelineConfig,
    table_name: str,
) -> None:
    context.log.info("Cleaning temporary death files")
    
    # Clear Redis death data
    r = get_redis_connection(config)
    r.delete("death_raw")
    
    # Remove SQL file
    sql_path = os.path.join(config.sql_dir, "tmp", "death_insert.sql")
    if os.path.exists(sql_path):
        os.remove(sql_path)
    
    context.log.info("Temporary death files cleaned")


@op(
    description="Generate SQL insertion statements for plant data",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def create_plant_persist_sql_query(
    context: OpExecutionContext,
    config: PipelineConfig,
    thermal_clean_path: str,
    nuclear_clean_path: str,
) -> str:
    output_path = os.path.join(config.sql_dir, "tmp", "plant_insert.sql")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    context.log.info("Generating plant SQL insert statements")
    
    import csv
    
    sql_statements = []
    
    # Process thermal plants
    if os.path.exists(thermal_clean_path):
        with open(thermal_clean_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get("name", row.get("nom", "Unknown")).replace("'", "''")
                plant_type = "thermal"
                capacity = row.get("capacity", row.get("puissance", "0"))
                location = row.get("location", row.get("commune", "Unknown")).replace("'", "''")
                sql = f"INSERT INTO power_plants (name, type, capacity_mw, location) VALUES ('{name}', '{plant_type}', {capacity}, '{location}');"
                sql_statements.append(sql)
    
    # Process nuclear plants
    if os.path.exists(nuclear_clean_path):
        with open(nuclear_clean_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get("name", row.get("nom", "Unknown")).replace("'", "''")
                plant_type = "nuclear"
                capacity = row.get("capacity", row.get("puissance", "0"))
                location = row.get("location", row.get("commune", "Unknown")).replace("'", "''")
                sql = f"INSERT INTO power_plants (name, type, capacity_mw, location) VALUES ('{name}', '{plant_type}', {capacity}, '{location}');"
                sql_statements.append(sql)
    
    with open(output_path, "w", encoding="utf-8") as f:
        f.write("\n".join(sql_statements))
    
    context.log.info(f"Generated {len(sql_statements)} plant SQL statements")
    return output_path


@op(
    description="Insert plant data into PostgreSQL",
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def store_plants_in_postgres(
    context: OpExecutionContext,
    config: PipelineConfig,
    sql_path: str,
) -> str:
    context.log.info(f"Executing plant SQL from {sql_path}")
    
    if not os.path.exists(sql_path):
        context.log.warning("SQL file not found, skipping")
        return "power_plants"
    
    with open(sql_path, "r", encoding="utf-8") as f:
        sql_content = f.read()
    
    conn = get_postgres_connection(config)
    try:
        cursor = conn.cursor()
        for statement in sql_content.split(";"):
            if statement.strip():
                cursor.execute(statement)
        conn.commit()
        context.log.info("Plant data inserted successfully")
    finally:
        conn.close()
    
    return "power_plants"


# =============================================================================
# GRAPHS
# =============================================================================

@graph(description="Ingestion pipeline stage")
def ingestion_pipeline():
    start = ingestion_start()
    
    # Parallel downloads
    geo_path = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_resources_json = get_death_resource_list()
    thermal_json = get_thermal_json()
    
    # Sequential processing after downloads
    nuclear_csv = get_nuclear_data(nuclear_json)
    death_files = get_death_resources(death_resources_json)
    thermal_csv = get_thermal_data(thermal_json)
    
    # End gate - waits for all branches
    ingestion_end(
        nuclear_done=nuclear_csv,
        death_done=death_files,
        thermal_done=thermal_csv,
        geo_done=geo_path,
    )


@graph(description="Staging pipeline stage")
def staging_pipeline():
    start = staging_start()
    
    # Plant data pipeline
    nuclear_clean = import_nuclear_clean_data()
    thermal_clean = import_thermal_clean_data()
    power_table = create_power_plants_table(start)
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    plants_result = store_plants_in_postgres(plant_sql)
    
    # Death data pipeline
    death_table = create_death_table(start)
    redis_key, imported_files = load_data_from_ingestion()
    death_sql = cleanse_death_data(redis_key)
    proceed, checked_sql = death_emptiness_check(death_sql)
    
    # Conditional branch for death persistence
    deaths_result = store_deaths_in_postgres(proceed, checked_sql)
    clean_result = clean_tmp_death_files(deaths_result)
    
    # End gate
    staging_end(plants_done=plants_result, death_done=clean_result)


# =============================================================================
# MAIN JOB
# =============================================================================

@job(
    description="Government Data Integration Pipeline",
    config=PipelineConfig,
)
def global_dag():
    start = start_global()
    ingestion = ingestion_pipeline(start)
    staging = staging_pipeline(ingestion)
    end_global(staging)


# =============================================================================
# DEFINITIONS AND EXECUTION
# =============================================================================

defs = Definitions(
    jobs=[global_dag],
)


if __name__ == "__main__":
    global_dag.execute_in_process()