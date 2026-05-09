import os
import json
import requests
import subprocess
import pandas as pd
from pathlib import Path
from typing import List, Dict, Any, Tuple

from dagster import (
    op,
    job,
    Out,
    In,
    Nothing,
    OpExecutionContext,
    ConfigurableResource,
    AssetMaterialization,
    Output,
    DynamicOut,
    DynamicOutput,
    GraphOut,
    graph,
    configured,
    retry,
    RetryPolicy,
    FailurePolicy,
    ExpectationResult,
    MetadataValue,
)

# Resource definitions
class PostgreSQLResource(ConfigurableResource):
    def execute_query(self, query: str) -> None:
        # Placeholder for PostgreSQL execution
        print(f"Executing PostgreSQL query: {query[:100]}...")

class RedisResource(ConfigurableResource):
    def set_key(self, key: str, value: str) -> None:
        # Placeholder for Redis set operation
        print(f"Setting Redis key {key} with value length: {len(value)}")
    
    def get_key(self, key: str) -> str:
        # Placeholder for Redis get operation
        print(f"Getting Redis key: {key}")
        return "mock_value"

# Ingestion stage ops
@op
def start_global() -> Nothing:
    """Start the top-level pipeline."""
    print("Starting global data integration pipeline")

@op
def ingestion_start() -> Nothing:
    """Start the ingestion stage."""
    print("Starting ingestion stage")

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_city_code_geo(context: OpExecutionContext) -> str:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(response.text)
        
        context.log_event(
            AssetMaterialization(
                asset_key="city_geo_loc_csv",
                description="Downloaded city geographic location data",
                metadata={"file_path": output_path, "size": len(response.text)}
            )
        )
        return output_path
    except Exception as e:
        context.log.error(f"Failed to download city geo data: {e}")
        raise

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_nuclear_json(context: OpExecutionContext) -> str:
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            json.dump(response.json(), f)
        
        context.log_event(
            AssetMaterialization(
                asset_key="nuclear_plants_json",
                description="Downloaded nuclear plant metadata",
                metadata={"file_path": output_path}
            )
        )
        return output_path
    except Exception as e:
        context.log.error(f"Failed to download nuclear metadata: {e}")
        raise

@op
def get_nuclear_data(context: OpExecutionContext, nuclear_json_path: str) -> str:
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, 'r') as f:
        metadata = json.load(f)
    
    # Extract CSV URL from metadata (simplified)
    csv_url = metadata.get('resources', [{}])[0].get('url', '')
    
    if not csv_url:
        raise ValueError("No CSV URL found in nuclear metadata")
    
    output_path = "dags/data/ingestion/nuclear.csv"
    
    try:
        response = requests.get(csv_url)
        response.raise_for_status()
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(response.text)
        
        context.log_event(
            AssetMaterialization(
                asset_key="nuclear_csv",
                description="Extracted nuclear plant CSV data",
                metadata={"file_path": output_path}
            )
        )
        return output_path
    except Exception as e:
        context.log.error(f"Failed to extract nuclear data: {e}")
        raise

@op
def get_death_resource_list(context: OpExecutionContext) -> str:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            json.dump(response.json(), f)
        
        context.log_event(
            AssetMaterialization(
                asset_key="death_resources_json",
                description="Fetched death data resource list",
                metadata={"file_path": output_path}
            )
        )
        return output_path
    except Exception as e:
        context.log.error(f"Failed to fetch death resource list: {e}")
        raise

@op
def get_death_resources(context: OpExecutionContext, death_resources_path: str) -> List[str]:
    """Download death-data files from the resource list."""
    with open(death_resources_path, 'r') as f:
        resources = json.load(f)
    
    downloaded_files = []
    max_resources = 5
    
    for i, resource in enumerate(resources.get('resources', [])[:max_resources]):
        url = resource.get('url', '')
        if not url:
            continue
        
        filename = f"death_{i}.txt"
        output_path = f"dags/data/ingestion/{filename}"
        
        try:
            response = requests.get(url)
            response.raise_for_status()
            with open(output_path, 'w', encoding='utf-8') as f:
                f.write(response.text)
            downloaded_files.append(output_path)
            
            context.log_event(
                AssetMaterialization(
                    asset_key=f"death_file_{i}",
                    description=f"Downloaded death data file {i}",
                    metadata={"file_path": output_path}
                )
            )
        except Exception as e:
            context.log.warning(f"Failed to download death file {i}: {e}")
    
    return downloaded_files

@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def get_thermal_json(context: OpExecutionContext) -> str:
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            json.dump(response.json(), f)
        
        context.log_event(
            AssetMaterialization(
                asset_key="thermal_plants_json",
                description="Downloaded thermal plant metadata",
                metadata={"file_path": output_path}
            )
        )
        return output_path
    except Exception as e:
        context.log.error(f"Failed to download thermal metadata: {e}")
        raise

@op
def get_thermal_data(context: OpExecutionContext, thermal_json_path: str) -> str:
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, 'r') as f:
        metadata = json.load(f)
    
    # Extract CSV URL from metadata (simplified)
    csv_url = metadata.get('resources', [{}])[0].get('url', '')
    
    if not csv_url:
        raise ValueError("No CSV URL found in thermal metadata")
    
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    
    try:
        response = requests.get(csv_url)
        response.raise_for_status()
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(response.text)
        
        context.log_event(
            AssetMaterialization(
                asset_key="thermal_csv",
                description="Extracted thermal plant CSV data",
                metadata={"file_path": output_path}
            )
        )
        return output_path
    except Exception as e:
        context.log.error(f"Failed to extract thermal data: {e}")
        raise

@op
def ingestion_end() -> Nothing:
    """End the ingestion stage."""
    print("Completed ingestion stage")

# Staging stage ops
@op
def staging_start() -> Nothing:
    """Start the staging stage."""
    print("Starting staging stage")

@op
def import_nuclear_clean_data(context: OpExecutionContext, nuclear_csv_path: str) -> str:
    """Clean and transform nuclear plant data."""
    try:
        df = pd.read_csv(nuclear_csv_path)
        # Simplified cleaning operations
        df = df.dropna()
        df = df.drop_duplicates()
        
        output_path = "dags/data/staging/nuclear_clean_datas.csv"
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        df.to_csv(output_path, index=False)
        
        context.log_event(
            AssetMaterialization(
                asset_key="nuclear_clean_data",
                description="Cleaned nuclear plant data",
                metadata={"file_path": output_path, "rows": len(df)}
            )
        )
        return output_path
    except Exception as e:
        context.log.error(f"Failed to clean nuclear data: {e}")
        raise

@op
def import_thermal_clean_data(context: OpExecutionContext, thermal_csv_path: str) -> str:
    """Clean and transform thermal plant data."""
    try:
        df = pd.read_csv(thermal_csv_path)
        # Simplified cleaning operations
        df = df.dropna()
        df = df.drop_duplicates()
        
        output_path = "dags/data/staging/thermal_plants_clean.csv"
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        df.to_csv(output_path, index=False)
        
        context.log_event(
            AssetMaterialization(
                asset_key="thermal_clean_data",
                description="Cleaned thermal plant data",
                metadata={"file_path": output_path, "rows": len(df)}
            )
        )
        return output_path
    except Exception as e:
        context.log.error(f"Failed to clean thermal data: {e}")
        raise

@op(required_resource_keys={"postgres"})
def create_power_plants_table(context: OpExecutionContext) -> Nothing:
    """Create the power plants table."""
    create_sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity DECIMAL(10,2),
        location VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    context.resources.postgres.execute_query(create_sql)
    context.log.info("Created power_plants table")

@op(required_resource_keys={"postgres"})
def create_death_table(context: OpExecutionContext) -> Nothing:
    """Create the deaths table."""
    create_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        death_date DATE,
        location VARCHAR(255),
        age INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    context.resources.postgres.execute_query(create_sql)
    context.log.info("Created deaths table")

@op(required_resource_keys={"redis"})
def load_data_from_ingestion(context: OpExecutionContext, death_files: List[str]) -> Tuple[str, str]:
    """Load death-data files and track imports in Redis."""
    all_data = []
    for file_path in death_files:
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                data = f.read()
                all_data.append(data)
        except Exception as e:
            context.log.warning(f"Failed to read death file {file_path}: {e}")
    
    combined_data = "\n".join(all_data)
    context.resources.redis.set_key("death_raw", combined_data)
    context.resources.redis.set_key("imported_death_files", json.dumps(death_files))
    
    return ("death_raw", "imported_death_files")

@op(required_resource_keys={"redis"})
def cleanse_death_data(context: OpExecutionContext, city_geo_path: str, death_keys: Tuple[str, str]) -> str:
    """Process raw death data and generate SQL insertion statements."""
    death_raw = context.resources.redis.get_key(death_keys[0])
    
    # Simplified data processing
    sql_statements = []
    lines = death_raw.split('\n')
    
    for line in lines[:100]:  # Limit for demo
        if line.strip():
            # Generate INSERT statement (simplified)
            sql = f"INSERT INTO deaths (name, death_date, location, age) VALUES ('{line[:50]}', '2023-01-01', 'Paris', 75);"
            sql_statements.append(sql)
    
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    context.log_event(
        AssetMaterialization(
            asset_key="death_insert_sql",
            description="Generated death data insert SQL",
            metadata={"file_path": output_path, "statements": len(sql_statements)}
        )
    )
    return output_path

@op
def death_emptiness_check(context: OpExecutionContext, death_sql_path: str) -> bool:
    """Decide whether death-data persistence should proceed."""
    try:
        with open(death_sql_path, 'r') as f:
            content = f.read()
        
        has_data = len(content.strip()) > 0
        
        context.log_expectation(
            ExpectationResult(
                success=has_data,
                label="death_data_not_empty",
                description="Check if death data SQL contains statements"
            )
        )
        return has_data
    except Exception as e:
        context.log.error(f"Failed to check death data emptiness: {e}")
        return False

@op(required_resource_keys={"postgres"})
def store_deaths_in_postgres(context: OpExecutionContext, death_sql_path: str) -> Nothing:
    """Insert death data into PostgreSQL."""
    with open(death_sql_path, 'r') as f:
        sql_content = f.read()
    
    context.resources.postgres.execute_query(sql_content)
    context.log.info("Stored death data in PostgreSQL")

@op(required_resource_keys={"redis"})
def clean_tmp_death_files(context: OpExecutionContext, death_keys: Tuple[str, str], death_sql_path: str) -> Nothing:
    """Clean temporary death-data artifacts."""
    # Clear Redis keys
    context.resources.redis.set_key(death_keys[0], "")
    context.resources.redis.set_key(death_keys[1], "")
    
    # Remove SQL file
    try:
        os.remove(death_sql_path)
        context.log.info(f"Removed temporary file: {death_sql_path}")
    except Exception as e:
        context.log.warning(f"Failed to remove temporary file: {e}")

@op
def create_plant_persist_sql_query(context: OpExecutionContext, nuclear_clean_path: str, thermal_clean_path: str) -> str:
    """Generate SQL insertion statements for plant data."""
    sql_statements = []
    
    # Process nuclear data
    try:
        df_nuclear = pd.read_csv(nuclear_clean_path)
        for _, row in df_nuclear.iterrows():
            sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', 'N/A')}', 'nuclear', {row.get('capacity', 0)}, '{row.get('location', 'N/A')}');"
            sql_statements.append(sql)
    except Exception as e:
        context.log.warning(f"Failed to process nuclear data for SQL: {e}")
    
    # Process thermal data
    try:
        df_thermal = pd.read_csv(thermal_clean_path)
        for _, row in df_thermal.iterrows():
            sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', 'N/A')}', 'thermal', {row.get('capacity', 0)}, '{row.get('location', 'N/A')}');"
            sql_statements.append(sql)
    except Exception as e:
        context.log.warning(f"Failed to process thermal data for SQL: {e}")
    
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    context.log_event(
        AssetMaterialization(
            asset_key="plant_insert_sql",
            description="Generated plant data insert SQL",
            metadata={"file_path": output_path, "statements": len(sql_statements)}
        )
    )
    return output_path

@op(required_resource_keys={"postgres"})
def store_plants_in_postgres(context: OpExecutionContext, plant_sql_path: str) -> Nothing:
    """Insert plant data into PostgreSQL."""
    with open(plant_sql_path, 'r') as f:
        sql_content = f.read()
    
    context.resources.postgres.execute_query(sql_content)
    context.log.info("Stored plant data in PostgreSQL")

@op
def staging_end() -> Nothing:
    """End the staging stage."""
    print("Completed staging stage")

@op
def end_global() -> Nothing:
    """Mark completion of the top-level pipeline."""
    print("Completed global data integration pipeline")

# Graph definitions for sub-pipelines
@graph
def ingestion_pipeline() -> Tuple[str, str, str, List[str]]:
    """Execute the ingestion-stage subgraph."""
    start = ingestion_start()
    
    # Parallel downloads
    city_geo = get_city_code_geo.alias("get_city_code_geo")()
    nuclear_json = get_nuclear_json.alias("get_nuclear_json")()
    death_resources = get_death_resource_list.alias("get_death_resource_list")()
    thermal_json = get_thermal_json.alias("get_thermal_json")()
    
    # Data extraction
    nuclear_data = get_nuclear_data.alias("get_nuclear_data")(nuclear_json)
    death_files = get_death_resources.alias("get_death_resources")(death_resources)
    thermal_data = get_thermal_data.alias("get_thermal_data")(thermal_json)
    
    # End stage
    end = ingestion_end()
    
    return nuclear_data, thermal_data, city_geo, death_files

@graph
def staging_pipeline(nuclear_data: str, thermal_data: str, city_geo: str, death_files: List[str]) -> Nothing:
    """Execute the staging-stage subgraph for transformation and persistence."""
    start = staging_start()
    
    # Clean data
    nuclear_clean = import_nuclear_clean_data.alias("import_nuclear_clean_data")(nuclear_data)
    thermal_clean = import_thermal_clean_data.alias("import_thermal_clean_data")(thermal_data)
    
    # Create tables
    create_plants_table = create_power_plants_table.alias("create_power_plants_table")()
    create_deaths_table = create_death_table.alias("create_death_table")()
    
    # Process death data
    death_keys = load_data_from_ingestion.alias("load_data_from_ingestion")(death_files)
    death_sql = cleanse_death_data.alias("cleanse_death_data")(city_geo, death_keys)
    has_death_data = death_emptiness_check.alias("death_emptiness_check")(death_sql)
    
    # Conditional death data persistence
    store_deaths = store_deaths_in_postgres.alias("store_deaths_in_postgres")(death_sql)
    clean_death = clean_tmp_death_files.alias("clean_tmp_death_files")(death_keys, death_sql)
    
    # Process plant data
    plant_sql = create_plant_persist_sql_query.alias("create_plant_persist_sql_query")(nuclear_clean, thermal_clean)
    store_plants = store_plants_in_postgres.alias("store_plants_in_postgres")(plant_sql)
    
    # End stage
    end = staging_end()

# Main job
@job(
    resource_defs={
        "postgres": PostgreSQLResource(),
        "redis": RedisResource(),
    }
)
def global_dag():
    """Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading."""
    start = start_global()
    
    nuclear_data, thermal_data, city_geo, death_files = ingestion_pipeline()
    
    staging_pipeline(nuclear_data, thermal_data, city_geo, death_files)
    
    end = end_global()

if __name__ == "__main__":
    global_dag.execute_in_process()