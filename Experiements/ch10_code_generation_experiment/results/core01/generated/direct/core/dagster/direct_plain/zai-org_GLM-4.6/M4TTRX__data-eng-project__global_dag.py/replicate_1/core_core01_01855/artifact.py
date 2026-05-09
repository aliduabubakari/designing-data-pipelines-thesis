import os
import json
import requests
import subprocess
import pandas as pd
from typing import List, Dict, Any, Tuple
from pathlib import Path

from dagster import (
    op,
    job,
    graph,
    In,
    Out,
    Nothing,
    OpExecutionContext,
    AssetMaterialization,
    ExpectationResult,
    MetadataValue,
    configurable,
    retry,
    RetryPolicy,
    DynamicOut,
    DynamicOutput,
)


# Resources
@configurable
class PostgresResource:
    def __init__(self, connection_string: str = "postgresql://localhost:5432/postgres"):
        self.connection_string = connection_string

    def execute_query(self, query: str) -> None:
        import psycopg2
        conn = psycopg2.connect(self.connection_string)
        with conn.cursor() as cur:
            cur.execute(query)
        conn.commit()
        conn.close()


@configurable
class RedisResource:
    def __init__(self, host: str = "localhost", port: int = 6379):
        self.host = host
        self.port = port

    def set_key(self, key: str, value: str) -> None:
        import redis
        r = redis.Redis(host=self.host, port=self.port)
        r.set(key, value)

    def get_key(self, key: str) -> str:
        import redis
        r = redis.Redis(host=self.host, port=self.port)
        return r.get(key).decode('utf-8') if r.get(key) else None

    def delete_key(self, key: str) -> None:
        import redis
        r = redis.Redis(host=self.host, port=self.port)
        r.delete(key)


# Global start/end ops
@op
def start_global() -> Nothing:
    """Start the top-level pipeline."""
    return Nothing


@op
def end_global() -> Nothing:
    """Mark completion of the top-level pipeline."""
    return Nothing


# Ingestion pipeline ops
@op
def ingestion_start() -> Nothing:
    """Start the ingestion stage."""
    return Nothing


@op(
    retry_policy=RetryPolicy(max_retries=1, delay=10)
)
def get_city_code_geo(context: OpExecutionContext) -> str:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "city_geo_loc.csv"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    context.log.info(f"Downloaded city geo data to {output_path}")
    return str(output_path)


@op(
    retry_policy=RetryPolicy(max_retries=1, delay=10)
)
def get_nuclear_json(context: OpExecutionContext) -> str:
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "nuclear_plants.json"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    context.log.info(f"Downloaded nuclear metadata to {output_path}")
    return str(output_path)


@op
def get_nuclear_data(context: OpExecutionContext, nuclear_json_path: str) -> str:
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
        raise ValueError("No CSV resource found in nuclear metadata")
    
    output_dir = Path("dags/data/ingestion")
    output_path = output_dir / "nuclear.csv"
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    context.log.info(f"Extracted nuclear data to {output_path}")
    return str(output_path)


@op
def get_death_resource_list(context: OpExecutionContext) -> str:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "death_resources.json"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    context.log.info(f"Fetched death resource list to {output_path}")
    return str(output_path)


@op
def get_death_resources(context: OpExecutionContext, death_resources_path: str) -> List[str]:
    """Download death-data files from the resource list."""
    with open(death_resources_path, 'r') as f:
        resources = json.load(f)
    
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    downloaded_files = []
    
    max_resources = 5
    for i, resource in enumerate(resources.get('resources', [])[:max_resources]):
        if resource.get('format', '').lower() == 'txt':
            url = resource.get('url')
            if url:
                filename = f"death_{i}.txt"
                output_path = output_dir / filename
                
                response = requests.get(url)
                response.raise_for_status()
                
                with open(output_path, 'wb') as f:
                    f.write(response.content)
                
                downloaded_files.append(str(output_path))
                context.log.info(f"Downloaded death data to {output_path}")
    
    return downloaded_files


@op(
    retry_policy=RetryPolicy(max_retries=1, delay=10)
)
def get_thermal_json(context: OpExecutionContext) -> str:
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "thermal_plants.json"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    context.log.info(f"Downloaded thermal metadata to {output_path}")
    return str(output_path)


@op
def get_thermal_data(context: OpExecutionContext, thermal_json_path: str) -> str:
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
        raise ValueError("No CSV resource found in thermal metadata")
    
    output_dir = Path("dags/data/ingestion")
    output_path = output_dir / "thermal_plants_.csv"
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    context.log.info(f"Extracted thermal data to {output_path}")
    return str(output_path)


@op
def ingestion_end() -> Nothing:
    """End the ingestion stage."""
    return Nothing


# Staging pipeline ops
@op
def staging_start() -> Nothing:
    """Start the staging stage."""
    return Nothing


@op
def import_nuclear_clean_data(context: OpExecutionContext, nuclear_csv_path: str) -> str:
    """Clean and transform nuclear plant data."""
    df = pd.read_csv(nuclear_csv_path)
    
    # Basic cleaning - remove nulls and standardize columns
    df = df.dropna()
    df.columns = [col.lower().replace(' ', '_') for col in df.columns]
    
    output_dir = Path("dags/data/staging")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "nuclear_clean_datas.csv"
    
    df.to_csv(output_path, index=False)
    context.log.info(f"Cleaned nuclear data saved to {output_path}")
    return str(output_path)


@op
def import_thermal_clean_data(context: OpExecutionContext, thermal_csv_path: str) -> str:
    """Clean and transform thermal plant data."""
    df = pd.read_csv(thermal_csv_path)
    
    # Basic cleaning - remove nulls and standardize columns
    df = df.dropna()
    df.columns = [col.lower().replace(' ', '_') for col in df.columns]
    
    output_dir = Path("dags/data/staging")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "thermal_plants_clean.csv"
    
    df.to_csv(output_path, index=False)
    context.log.info(f"Cleaned thermal data saved to {output_path}")
    return str(output_path)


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
    return Nothing


@op(required_resource_keys={"postgres"})
def create_death_table(context: OpExecutionContext) -> Nothing:
    """Create the deaths table."""
    create_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        first_name VARCHAR(100),
        last_name VARCHAR(100),
        death_date DATE,
        city VARCHAR(100),
        department VARCHAR(50),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    context.resources.postgres.execute_query(create_sql)
    context.log.info("Created deaths table")
    return Nothing


@op(required_resource_keys={"redis"})
def load_data_from_ingestion(context: OpExecutionContext, death_files: List[str]) -> Tuple[str, str]:
    """Load death-data files and track imports in Redis."""
    all_data = []
    for file_path in death_files:
        with open(file_path, 'r') as f:
            all_data.extend(f.readlines())
    
    # Store raw data in Redis
    raw_data_key = "death_raw"
    context.resources.redis.set_key(raw_data_key, json.dumps(all_data))
    
    # Track imported files
    imported_key = "imported_death_files"
    context.resources.redis.set_key(imported_key, json.dumps(death_files))
    
    context.log.info(f"Loaded {len(death_files)} death files to Redis")
    return raw_data_key, imported_key


@op(required_resource_keys={"redis"})
def cleanse_death_data(context: OpExecutionContext, raw_data_key: str, city_geo_path: str) -> str:
    """Process raw death data and generate SQL insertion statements."""
    raw_data = json.loads(context.resources.redis.get_key(raw_data_key))
    city_df = pd.read_csv(city_geo_path)
    
    # Process death records
    insert_statements = []
    for line in raw_data:
        # Simple parsing - adjust based on actual format
        parts = line.strip().split(',')
        if len(parts) >= 3:
            first_name = parts[0].strip()
            last_name = parts[1].strip()
            death_date = parts[2].strip()
            city = parts[3].strip() if len(parts) > 3 else ""
            
            # Generate insert statement
            stmt = f"INSERT INTO deaths (first_name, last_name, death_date, city) VALUES ('{first_name}', '{last_name}', '{death_date}', '{city}');"
            insert_statements.append(stmt)
    
    # Write SQL to file
    output_dir = Path("dags/sql/tmp")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "death_insert.sql"
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    context.log.info(f"Generated death insert SQL with {len(insert_statements)} statements")
    return str(output_path)


@op
def death_emptiness_check(context: OpExecutionContext, death_sql_path: str) -> bool:
    """Decide whether death-data persistence should proceed."""
    with open(death_sql_path, 'r') as f:
        content = f.read().strip()
    
    has_data = bool(content and content != "")
    context.log.info(f"Death data check: {'has data' if has_data else 'no data'}")
    return has_data


@op(required_resource_keys={"postgres"})
def store_deaths_in_postgres(context: OpExecutionContext, death_sql_path: str) -> Nothing:
    """Insert death data into PostgreSQL."""
    with open(death_sql_path, 'r') as f:
        sql_content = f.read()
    
    if sql_content.strip():
        context.resources.postgres.execute_query(sql_content)
        context.log.info("Inserted death data into PostgreSQL")
    return Nothing


@op(required_resource_keys={"redis"})
def clean_tmp_death_files(context: OpExecutionContext, raw_data_key: str, death_sql_path: str) -> Nothing:
    """Clean temporary death-data artifacts."""
    # Clean Redis
    context.resources.redis.delete_key(raw_data_key)
    
    # Remove SQL file
    if os.path.exists(death_sql_path):
        os.remove(death_sql_path)
    
    context.log.info("Cleaned temporary death artifacts")
    return Nothing


@op
def create_plant_persist_sql_query(context: OpExecutionContext, thermal_clean_path: str, nuclear_clean_path: str) -> str:
    """Generate SQL insertion statements for plant data."""
    thermal_df = pd.read_csv(thermal_clean_path)
    nuclear_df = pd.read_csv(nuclear_clean_path)
    
    # Combine data
    thermal_df['type'] = 'thermal'
    nuclear_df['type'] = 'nuclear'
    combined_df = pd.concat([thermal_df, nuclear_df], ignore_index=True)
    
    # Generate insert statements
    insert_statements = []
    for _, row in combined_df.iterrows():
        name = row.get('name', '')
        plant_type = row.get('type', '')
        capacity = row.get('capacity', 0)
        location = row.get('location', '')
        
        stmt = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{name}', '{plant_type}', {capacity}, '{location}');"
        insert_statements.append(stmt)
    
    # Write SQL to file
    output_dir = Path("dags/sql/tmp")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "plant_insert.sql"
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    context.log.info(f"Generated plant insert SQL with {len(insert_statements)} statements")
    return str(output_path)


@op(required_resource_keys={"postgres"})
def store_plants_in_postgres(context: OpExecutionContext, plant_sql_path: str) -> Nothing:
    """Insert plant data into PostgreSQL."""
    with open(plant_sql_path, 'r') as f:
        sql_content = f.read()
    
    if sql_content.strip():
        context.resources.postgres.execute_query(sql_content)
        context.log.info("Inserted plant data into PostgreSQL")
    return Nothing


@op
def staging_end() -> Nothing:
    """End the staging stage."""
    return Nothing


# Graph for conditional death data processing
@graph
def death_processing_graph(has_data: bool, death_sql_path: str, raw_data_key: str):
    if has_data:
        store_deaths_in_postgres(death_sql_path)
        clean_tmp_death_files(raw_data_key, death_sql_path)
    staging_end()


# Main ingestion graph
@graph
def ingestion_pipeline():
    start = ingestion_start()
    
    # Parallel downloads
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_resources = get_death_resource_list()
    thermal_json = get_thermal_json()
    
    # Data extraction
    nuclear_data = get_nuclear_data(nuclear_json)
    death_files = get_death_resources(death_resources)
    thermal_data = get_thermal_data(thermal_json)
    
    # End stage
    ingestion_end()
    
    return {
        "city_geo": city_geo,
        "nuclear_data": nuclear_data,
        "death_files": death_files,
        "thermal_data": thermal_data
    }


# Main staging graph
@graph
def staging_pipeline(ingestion_outputs: Dict[str, Any]):
    start = staging_start()
    
    # Clean power plant data
    nuclear_clean = import_nuclear_clean_data(ingestion_outputs["nuclear_data"])
    thermal_clean = import_thermal_clean_data(ingestion_outputs["thermal_data"])
    
    # Create tables
    create_power_plants_table()
    create_death_table()
    
    # Process death data
    raw_data_key, imported_key = load_data_from_ingestion(ingestion_outputs["death_files"])
    death_sql = cleanse_death_data(raw_data_key, ingestion_outputs["city_geo"])
    has_death_data = death_emptiness_check(death_sql)
    
    # Process plant data
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    store_plants_in_postgres(plant_sql)
    
    # Conditional death processing
    death_processing_graph(has_death_data, death_sql, raw_data_key)


# Main job
@job(resource_defs={"postgres": PostgresResource(), "redis": RedisResource()})
def global_dag():
    start = start_global()
    ingestion_outputs = ingestion_pipeline()
    staging_pipeline(ingestion_outputs)
    end_global()


if __name__ == "__main__":
    global_dag.execute_in_process()