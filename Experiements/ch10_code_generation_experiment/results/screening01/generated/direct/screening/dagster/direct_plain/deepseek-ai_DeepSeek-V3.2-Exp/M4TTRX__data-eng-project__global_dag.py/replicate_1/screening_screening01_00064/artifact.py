import json
import os
import subprocess
from typing import List, Dict, Any

import pandas as pd
import requests
from dagster import (
    OpExecutionContext,
    job,
    op,
    graph,
    Out,
    In,
    Nothing,
    get_dagster_logger,
    DynamicOut,
    DynamicOutput,
    op,
    graph_asset,
    AssetMaterialization,
    EventMetadata,
    Output,
)
from dagster._core.definitions.graph_definition import GraphDefinition
from redis import Redis

# Minimal resource/config stubs
POSTGRES_CONNECTION_STRING = "postgresql://user:password@localhost:5432/dbname"
REDIS_CONNECTION = {"host": "localhost", "port": 6379, "db": 0}

logger = get_dagster_logger()

# Helper functions for data processing
def extract_csv_from_json(json_path: str, output_path: str, resource_key: str = "resources"):
    """Extract CSV URL from JSON metadata and download it."""
    with open(json_path, "r") as f:
        data = json.load(f)
    
    # Find CSV resource
    csv_url = None
    for resource in data.get(resource_key, []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if csv_url:
        response = requests.get(csv_url)
        response.raise_for_status()
        with open(output_path, "wb") as f:
            f.write(response.content)
        logger.info(f"Downloaded CSV from {csv_url} to {output_path}")
    else:
        raise ValueError(f"No CSV resource found in {json_path}")

def download_death_resources(resource_list_path: str, max_resources: int = 5):
    """Download death data files from resource list."""
    with open(resource_list_path, "r") as f:
        data = json.load(f)
    
    resources = data.get("resources", [])
    downloaded_files = []
    
    for i, resource in enumerate(resources[:max_resources]):
        if resource.get("format", "").lower() == "txt":
            url = resource.get("url")
            if url:
                output_path = f"dags/data/ingestion/death_{i:03d}.txt"
                response = requests.get(url)
                response.raise_for_status()
                with open(output_path, "wb") as f:
                    f.write(response.content)
                downloaded_files.append(output_path)
                logger.info(f"Downloaded death data from {url} to {output_path}")
    
    return downloaded_files

def clean_nuclear_data(input_path: str, output_path: str):
    """Clean and transform nuclear plant data."""
    df = pd.read_csv(input_path)
    # Basic cleaning - remove duplicates, handle missing values
    df_clean = df.drop_duplicates().fillna({"capacity": 0})
    df_clean.to_csv(output_path, index=False)
    logger.info(f"Cleaned nuclear data saved to {output_path}")
    return output_path

def clean_thermal_data(input_path: str, output_path: str):
    """Clean and transform thermal plant data."""
    df = pd.read_csv(input_path)
    # Basic cleaning
    df_clean = df.drop_duplicates().fillna({"capacity": 0})
    df_clean.to_csv(output_path, index=False)
    logger.info(f"Cleaned thermal data saved to {output_path}")
    return output_path

def load_death_data_to_redis(death_files: List[str]):
    """Load death data files into Redis."""
    redis_client = Redis(**REDIS_CONNECTION)
    
    for file_path in death_files:
        with open(file_path, "r") as f:
            content = f.read()
        
        # Store in Redis with file name as key
        file_name = os.path.basename(file_path)
        redis_key = f"death_raw:{file_name}"
        redis_client.set(redis_key, content)
    
    # Track imported files
    imported_key = "imported_death_files"
    redis_client.set(imported_key, json.dumps(death_files))
    
    logger.info(f"Loaded {len(death_files)} death files to Redis")
    return death_files

def cleanse_death_data(city_geo_path: str):
    """Process raw death data and generate SQL insertion statements."""
    redis_client = Redis(**REDIS_CONNECTION)
    
    # Get list of imported files
    imported_key = "imported_death_files"
    death_files_json = redis_client.get(imported_key)
    death_files = json.loads(death_files_json) if death_files_json else []
    
    # Load city geo data
    city_df = pd.read_csv(city_geo_path)
    
    sql_statements = []
    
    for file_path in death_files:
        file_name = os.path.basename(file_path)
        redis_key = f"death_raw:{file_name}"
        raw_data = redis_client.get(redis_key)
        
        if raw_data:
            # Parse and process death data (simplified)
            lines = raw_data.decode().split('\n')
            for line in lines:
                if line.strip():
                    # Simplified processing - in reality would parse CSV/TSV
                    parts = line.split(',')
                    if len(parts) >= 3:
                        city_code = parts[0]
                        date = parts[1]
                        count = parts[2]
                        
                        # Find city in geo data
                        city_info = city_df[city_df['code_postal'] == city_code]
                        if not city_info.empty:
                            region = city_info.iloc[0].get('nom_region', 'Unknown')
                            department = city_info.iloc[0].get('nom_departement', 'Unknown')
                            
                            sql = f"""
                            INSERT INTO deaths (city_code, date, count, region, department, source_file)
                            VALUES ('{city_code}', '{date}', {count}, '{region}', '{department}', '{file_name}');
                            """
                            sql_statements.append(sql)
    
    # Write SQL to file
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, "w") as f:
        f.write('\n'.join(sql_statements))
    
    logger.info(f"Generated {len(sql_statements)} SQL statements in {output_path}")
    return output_path

def check_death_data_empty(sql_file_path: str):
    """Check if death data SQL file is empty."""
    with open(sql_file_path, "r") as f:
        content = f.read().strip()
    
    is_empty = len(content) == 0 or content.upper() == "INSERT" or "VALUES" not in content
    
    logger.info(f"Death data empty check: {is_empty}")
    return not is_empty  # Return True if we should proceed

def clean_tmp_death_files():
    """Clean temporary death data artifacts."""
    redis_client = Redis(**REDIS_CONNECTION)
    
    # Clean Redis keys
    imported_key = "imported_death_files"
    death_files_json = redis_client.get(imported_key)
    
    if death_files_json:
        death_files = json.loads(death_files_json)
        for file_path in death_files:
            file_name = os.path.basename(file_path)
            redis_key = f"death_raw:{file_name}"
            redis_client.delete(redis_key)
    
    redis_client.delete(imported_key)
    
    # Clean SQL file
    sql_file = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_file):
        os.remove(sql_file)
    
    logger.info("Cleaned temporary death files")
    return True

def create_plant_persist_sql(nuclear_clean_path: str, thermal_clean_path: str):
    """Generate SQL insertion statements for plant data."""
    nuclear_df = pd.read_csv(nuclear_clean_path)
    thermal_df = pd.read_csv(thermal_clean_path)
    
    sql_statements = []
    
    # Process nuclear plants
    for _, row in nuclear_df.iterrows():
        sql = f"""
        INSERT INTO power_plants (name, type, capacity, location, source)
        VALUES ('{row.get('name', '')}', 'nuclear', {row.get('capacity', 0)}, 
                '{row.get('location', '')}', 'nuclear');
        """
        sql_statements.append(sql)
    
    # Process thermal plants
    for _, row in thermal_df.iterrows():
        sql = f"""
        INSERT INTO power_plants (name, type, capacity, location, source)
        VALUES ('{row.get('name', '')}', 'thermal', {row.get('capacity', 0)}, 
                '{row.get('location', '')}', 'thermal');
        """
        sql_statements.append(sql)
    
    # Write SQL to file
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, "w") as f:
        f.write('\n'.join(sql_statements))
    
    logger.info(f"Generated {len(sql_statements)} plant SQL statements in {output_path}")
    return output_path

# Dagster Ops
@op(out={"result": Out()})
def start_global(context: OpExecutionContext):
    """Start the top-level pipeline."""
    logger.info("Starting global pipeline")
    return {"status": "started", "timestamp": context.run_id}

@op(out={"result": Out()})
def end_global(context: OpExecutionContext):
    """Mark completion of the top-level pipeline."""
    logger.info("Global pipeline completed")
    return {"status": "completed", "timestamp": context.run_id}

# Ingestion Pipeline Ops
@op(out={"result": Out()})
def get_city_code_geo(context: OpExecutionContext):
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    cmd = f"curl -L -o '{output_path}' '{url}'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise Exception(f"Failed to download city geo data: {result.stderr}")
    
    logger.info(f"Downloaded city geo data to {output_path}")
    return output_path

@op(out={"result": Out()})
def get_nuclear_json(context: OpExecutionContext):
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    cmd = f"curl -L -o '{output_path}' '{url}'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise Exception(f"Failed to download nuclear metadata: {result.stderr}")
    
    logger.info(f"Downloaded nuclear metadata to {output_path}")
    return output_path

@op(out={"result": Out()})
def get_nuclear_data(context: OpExecutionContext, nuclear_json_path: str):
    """Extract nuclear plant CSV data from metadata."""
    output_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    extract_csv_from_json(nuclear_json_path, output_path)
    return output_path

@op(out={"result": Out()})
def get_death_resource_list(context: OpExecutionContext):
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, "w") as f:
        json.dump(response.json(), f)
    
    logger.info(f"Downloaded death resource list to {output_path}")
    return output_path

@op(out={"result": Out()})
def get_death_resources(context: OpExecutionContext, resource_list_path: str):
    """Download death-data files from the resource list."""
    downloaded_files = download_death_resources(resource_list_path, max_resources=5)
    return downloaded_files

@op(out={"result": Out()})
def get_thermal_json(context: OpExecutionContext):
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    cmd = f"curl -L -o '{output_path}' '{url}'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise Exception(f"Failed to download thermal metadata: {result.stderr}")
    
    logger.info(f"Downloaded thermal metadata to {output_path}")
    return output_path

@op(out={"result": Out()})
def get_thermal_data(context: OpExecutionContext, thermal_json_path: str):
    """Extract thermal plant CSV data from metadata."""
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    extract_csv_from_json(thermal_json_path, output_path)
    return output_path

@op(out={"result": Out()})
def ingestion_end(context: OpExecutionContext, 
                  nuclear_data: str, 
                  death_resources: List[str], 
                  thermal_data: str, 
                  city_geo: str):
    """End the ingestion stage."""
    logger.info("Ingestion pipeline completed")
    return {
        "nuclear_data": nuclear_data,
        "death_resources": death_resources,
        "thermal_data": thermal_data,
        "city_geo": city_geo
    }

# Staging Pipeline Ops
@op(out={"result": Out()})
def import_nuclear_clean_data(context: OpExecutionContext, nuclear_data_path: str):
    """Clean and transform nuclear plant data."""
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    clean_nuclear_data(nuclear_data_path, output_path)
    return output_path

@op(out={"result": Out()})
def import_thermal_clean_data(context: OpExecutionContext, thermal_data_path: str):
    """Clean and transform thermal plant data."""
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    clean_thermal_data(thermal_data_path, output_path)
    return output_path

@op(out={"result": Out()})
def create_power_plants_table(context: OpExecutionContext):
    """Create the power plants table."""
    # In a real implementation, this would execute SQL against PostgreSQL
    # For this stub, we'll just log and return success
    sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity FLOAT,
        location VARCHAR(255),
        source VARCHAR(50),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    logger.info("Creating power_plants table")
    # Execute SQL would go here
    # execute_sql(POSTGRES_CONNECTION_STRING, sql)
    
    context.log_event(
        AssetMaterialization(
            asset_key="power_plants_table",
            description="Created power plants table",
            metadata={
                "sql": EventMetadata.text(sql),
            }
        )
    )
    
    return True

@op(out={"result": Out()})
def create_death_table(context: OpExecutionContext):
    """Create the deaths table."""
    # In a real implementation, this would execute SQL against PostgreSQL
    sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        city_code VARCHAR(10),
        date DATE,
        count INTEGER,
        region VARCHAR(100),
        department VARCHAR(100),
        source_file VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    logger.info("Creating deaths table")
    # Execute SQL would go here
    # execute_sql(POSTGRES_CONNECTION_STRING, sql)
    
    context.log_event(
        AssetMaterialization(
            asset_key="deaths_table",
            description="Created deaths table",
            metadata={
                "sql": EventMetadata.text(sql),
            }
        )
    )
    
    return True

@op(out={"result": Out()})
def load_data_from_ingestion(context: OpExecutionContext, death_resources: List[str]):
    """Load death-data files and track imports in Redis."""
    loaded_files = load_death_data_to_redis(death_resources)
    return loaded_files

@op(out={"result": Out()})
def cleanse_death_data_op(context: OpExecutionContext, city_geo_path: str):
    """Process raw death data and generate SQL insertion statements."""
    sql_file = cleanse_death_data(city_geo_path)
    return sql_file

@op(out={"should_proceed": Out()})
def death_emptiness_check(context: OpExecutionContext, sql_file_path: str):
    """Decide whether death-data persistence should proceed."""
    should_proceed = check_death_data_empty(sql_file_path)
    return should_proceed

@op(out={"result": Out()})
def store_deaths_in_postgres(context: OpExecutionContext, sql_file_path: str):
    """Insert death data into PostgreSQL."""
    if not os.path.exists(sql_file_path):
        logger.warning(f"SQL file {sql_file_path} does not exist, skipping")
        return False
    
    with open(sql_file_path, "r") as f:
        sql = f.read()
    
    if sql.strip():
        logger.info(f"Executing death data SQL ({len(sql.splitlines())} statements)")
        # Execute SQL would go here
        # execute_sql(POSTGRES_CONNECTION_STRING, sql)
        
        context.log_event(
            AssetMaterialization(
                asset_key="deaths_data",
                description="Inserted death records",
                metadata={
                    "statements": EventMetadata.int(len(sql.splitlines())),
                }
            )
        )
        return True
    else:
        logger.info("No death data to insert")
        return False

@op(out={"result": Out()})
def clean_tmp_death_files_op(context: OpExecutionContext):
    """Clean temporary death-data artifacts."""
    clean_tmp_death_files()
    return True

@op(out={"result": Out()})
def create_plant_persist_sql_query(context: OpExecutionContext, 
                                   thermal_clean_path: str, 
                                   nuclear_clean_path: str):
    """Generate SQL insertion statements for plant data."""
    sql_file = create_plant_persist_sql(nuclear_clean_path, thermal_clean_path)
    return sql_file

@op(out={"result": Out()})
def store_plants_in_postgres(context: OpExecutionContext, sql_file_path: str):
    """Insert plant data into PostgreSQL."""
    if not os.path.exists(sql_file_path):
        logger.warning(f"SQL file {sql_file_path} does not exist, skipping")
        return False
    
    with open(sql_file_path, "r") as f:
        sql = f.read()
    
    if sql.strip():
        logger.info(f"Executing plant data SQL ({len(sql.splitlines())} statements)")
        # Execute SQL would go here
        # execute_sql(POSTGRES_CONNECTION_STRING, sql)
        
        context.log_event(
            AssetMaterialization(
                asset_key="power_plants_data",
                description="Inserted power plant records",
                metadata={
                    "statements": EventMetadata.int(len(sql.splitlines())),
                }
            )
        )
        return True
    else:
        logger.info("No plant data to insert")
        return False

@op(out={"result": Out()})
def staging_end(context: OpExecutionContext, 
                plants_stored: bool, 
                deaths_stored: bool, 
                files_cleaned: bool):
    """End the staging stage."""
    logger.info("Staging pipeline completed")
    return {
        "plants_stored": plants_stored,
        "deaths_stored": deaths_stored,
        "files_cleaned": files_cleaned
    }

# Graphs for nested pipelines
@graph
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_resource_list = get_death_resource_list()
    thermal_json = get_thermal_json()
    
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_resource_list)
    thermal_data = get_thermal_data(thermal_json)
    
    return ingestion_end(nuclear_data, death_resources, thermal_data, city_geo)

@graph
def staging_pipeline(ingestion_results):
    """Execute the staging-stage subgraph for transformation and persistence."""
    # Unpack ingestion results
    nuclear_data_path = ingestion_results["nuclear_data"]
    death_resources = ingestion_results["death_resources"]
    thermal_data_path = ingestion_results["thermal_data"]
    city_geo_path = ingestion_results["city_geo"]
    
    # Parallel processing of different data types
    nuclear_clean = import_nuclear_clean_data(nuclear_data_path)
    thermal_clean = import_thermal_clean_data(thermal_data_path)
    
    # Create tables
    power_plants_table = create_power_plants_table()
    death_table = create_death_table()
    
    # Plant data pipeline
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    plants_stored = store_plants_in_postgres(plant_sql)
    
    # Death data pipeline with conditional branch
    loaded_files = load_data_from_ingestion(death_resources)
    death_sql = cleanse_death_data_op(city_geo_path)
    should_proceed = death_emptiness_check(death_sql)
    
    # Conditional execution
    deaths_stored = store_deaths_in_postgres(death_sql)
    files_cleaned = clean_tmp_death_files_op()
    
    # Ensure dependencies
    death_table.set_upstream(loaded_files)
    death_sql.set_upstream(loaded_files)
    deaths_stored.set_upstream(should_proceed)
    files_cleaned.set_upstream(deaths_stored)
    
    # Plant data dependencies
    plant_sql.set_upstream(nuclear_clean)
    plant_sql.set_upstream(thermal_clean)
    plants_stored.set_upstream(power_plants_table)
    plants_stored.set_upstream(plant_sql)
    
    return staging_end(plants_stored, deaths_stored, files_cleaned)

# Main job
@job
def global_dag():
    """Government Data Integration Pipeline."""
    start = start_global()
    ingestion_results = ingestion_pipeline()
    staging_results = staging_pipeline(ingestion_results)
    end = end_global()
    
    # Set dependencies
    ingestion_results.set_upstream(start)
    staging_results.set_upstream(ingestion_results)
    end.set_upstream(staging_results)

if __name__ == "__main__":
    # Create necessary directories
    os.makedirs("dags/data/ingestion", exist_ok=True)
    os.makedirs("dags/data/staging", exist_ok=True)
    os.makedirs("dags/sql/tmp", exist_ok=True)
    
    # Execute the job
    result = global_dag.execute_in_process()
    print(f"Job completed with result: {result.success}")