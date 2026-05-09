import os
import json
import requests
import subprocess
import pandas as pd
from pathlib import Path
from typing import Dict, List, Any, Tuple

from dagster import (
    op,
    job,
    Out,
    In,
    Nothing,
    OpExecutionContext,
    ConfigurableResource,
    AssetMaterialization,
    ExpectationResult,
    Output,
    DynamicOutput,
    DynamicOut,
    graph,
    In,
    Out,
)


class PostgreSQLResource(ConfigurableResource):
    """PostgreSQL connection resource."""
    def execute_query(self, query: str) -> None:
        import psycopg2
        conn = psycopg2.connect(
            host="localhost",
            database="postgres_default",
            user="postgres",
            password="postgres"
        )
        with conn.cursor() as cur:
            cur.execute(query)
        conn.commit()
        conn.close()


class RedisResource(ConfigurableResource):
    """Redis connection resource."""
    def get_client(self):
        import redis
        return redis.Redis(host='localhost', port=6379, db=0)
    
    def set_key(self, key: str, value: str) -> None:
        client = self.get_client()
        client.set(key, value)
    
    def get_key(self, key: str) -> str:
        client = self.get_client()
        return client.get(key)
    
    def delete_key(self, key: str) -> None:
        client = self.get_client()
        client.delete(key)


# Top-level ops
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


@op
def get_city_code_geo(context: OpExecutionContext) -> str:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)
    
    context.log.info(f"Downloaded city geo data to {output_path}")
    return output_path


@op
def get_nuclear_json(context: OpExecutionContext) -> str:
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)
    
    context.log.info(f"Downloaded nuclear metadata to {output_path}")
    return output_path


@op
def get_nuclear_data(context: OpExecutionContext, nuclear_json_path: str) -> str:
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, 'r') as f:
        metadata = json.load(f)
    
    # Find the CSV resource URL
    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format') == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear metadata")
    
    output_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    response = requests.get(csv_url)
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    context.log.info(f"Extracted nuclear data to {output_path}")
    return output_path


@op
def get_death_resource_list(context: OpExecutionContext) -> str:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    response = requests.get(url)
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    context.log.info(f"Fetched death resource list to {output_path}")
    return output_path


@op
def get_death_resources(context: OpExecutionContext, death_resources_path: str) -> List[str]:
    """Download death-data files from the resource list."""
    with open(death_resources_path, 'r') as f:
        resources = json.load(f)
    
    downloaded_files = []
    max_resources = 5
    
    for i, resource in enumerate(resources.get('resources', [])[:max_resources]):
        if resource.get('format') == 'txt':
            url = resource.get('url')
            filename = f"death_{i}.txt"
            output_path = f"dags/data/ingestion/{filename}"
            
            response = requests.get(url)
            with open(output_path, 'wb') as f:
                f.write(response.content)
            
            downloaded_files.append(output_path)
            context.log.info(f"Downloaded death data to {output_path}")
    
    return downloaded_files


@op
def get_thermal_json(context: OpExecutionContext) -> str:
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)
    
    context.log.info(f"Downloaded thermal metadata to {output_path}")
    return output_path


@op
def get_thermal_data(context: OpExecutionContext, thermal_json_path: str) -> str:
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, 'r') as f:
        metadata = json.load(f)
    
    # Find the CSV resource URL
    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format') == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in thermal metadata")
    
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    response = requests.get(csv_url)
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    context.log.info(f"Extracted thermal data to {output_path}")
    return output_path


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
    
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    
    context.log.info(f"Cleaned nuclear data to {output_path}")
    return output_path


@op
def import_thermal_clean_data(context: OpExecutionContext, thermal_csv_path: str) -> str:
    """Clean and transform thermal plant data."""
    df = pd.read_csv(thermal_csv_path)
    
    # Basic cleaning - remove nulls and standardize columns
    df = df.dropna()
    df.columns = [col.lower().replace(' ', '_') for col in df.columns]
    
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    
    context.log.info(f"Cleaned thermal data to {output_path}")
    return output_path


@op
def create_power_plants_table(postgres: PostgreSQLResource) -> Nothing:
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
    postgres.execute_query(create_sql)
    return Nothing


@op
def create_death_table(postgres: PostgreSQLResource) -> Nothing:
    """Create the deaths table."""
    create_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        birth_date DATE,
        death_date DATE,
        location VARCHAR(255),
        city_code VARCHAR(10),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    postgres.execute_query(create_sql)
    return Nothing


@op
def load_data_from_ingestion(
    context: OpExecutionContext,
    death_files: List[str],
    redis: RedisResource
) -> Tuple[str, str]:
    """Load death-data files and track imports in Redis."""
    all_data = []
    
    for file_path in death_files:
        with open(file_path, 'r') as f:
            data = f.read()
            all_data.append(data)
    
    # Store in Redis
    redis.set_key("death_raw", json.dumps(all_data))
    redis.set_key("imported_death_files", json.dumps(death_files))
    
    context.log.info(f"Loaded {len(death_files)} death files into Redis")
    return "death_raw", "imported_death_files"


@op
def cleanse_death_data(
    context: OpExecutionContext,
    redis: RedisResource,
    city_geo_path: str
) -> str:
    """Process raw death data and generate SQL insertion statements."""
    # Get raw data from Redis
    raw_data = json.loads(redis.get_key("death_raw"))
    
    # Load city geo data for mapping
    city_df = pd.read_csv(city_geo_path)
    
    # Process death records
    insert_statements = []
    for data in raw_data:
        # Simple parsing - in real implementation would be more sophisticated
        lines = data.strip().split('\n')
        for line in lines:
            if line.strip():
                # Generate INSERT statement
                insert_sql = f"INSERT INTO deaths (name, location) VALUES ('{line.strip()}', 'UNKNOWN');"
                insert_statements.append(insert_sql)
    
    # Write SQL to file
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    context.log.info(f"Generated death insert SQL with {len(insert_statements)} statements")
    return output_path


@op
def death_emptiness_check(context: OpExecutionContext, death_sql_path: str) -> bool:
    """Decide whether death-data persistence should proceed."""
    with open(death_sql_path, 'r') as f:
        content = f.read().strip()
    
    should_proceed = len(content) > 0
    context.log.info(f"Death data emptiness check: proceed={should_proceed}")
    return should_proceed


@op
def store_deaths_in_postgres(postgres: PostgreSQLResource, death_sql_path: str) -> Nothing:
    """Insert death data into PostgreSQL."""
    with open(death_sql_path, 'r') as f:
        sql_content = f.read()
    
    if sql_content.strip():
        postgres.execute_query(sql_content)
    return Nothing


@op
def clean_tmp_death_files(
    context: OpExecutionContext,
    redis: RedisResource,
    death_sql_path: str
) -> Nothing:
    """Clean temporary death-data artifacts."""
    # Clean Redis
    redis.delete_key("death_raw")
    redis.delete_key("imported_death_files")
    
    # Remove SQL file
    if os.path.exists(death_sql_path):
        os.remove(death_sql_path)
    
    context.log.info("Cleaned temporary death files")
    return Nothing


@op
def create_plant_persist_sql_query(
    context: OpExecutionContext,
    thermal_clean_path: str,
    nuclear_clean_path: str
) -> str:
    """Generate SQL insertion statements for plant data."""
    # Load both datasets
    thermal_df = pd.read_csv(thermal_clean_path)
    nuclear_df = pd.read_csv(nuclear_clean_path)
    
    # Generate INSERT statements
    insert_statements = []
    
    for _, row in thermal_df.iterrows():
        values = "', '".join([str(v) for v in row.values])
        insert_sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{values}');"
        insert_statements.append(insert_sql)
    
    for _, row in nuclear_df.iterrows():
        values = "', '".join([str(v) for v in row.values])
        insert_sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{values}');"
        insert_statements.append(insert_sql)
    
    # Write SQL to file
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    context.log.info(f"Generated plant insert SQL with {len(insert_statements)} statements")
    return output_path


@op
def store_plants_in_postgres(postgres: PostgreSQLResource, plant_sql_path: str) -> Nothing:
    """Insert plant data into PostgreSQL."""
    with open(plant_sql_path, 'r') as f:
        sql_content = f.read()
    
    if sql_content.strip():
        postgres.execute_query(sql_content)
    return Nothing


@op
def staging_end() -> Nothing:
    """End the staging stage."""
    return Nothing


# Define the ingestion subgraph
@graph
def ingestion_pipeline() -> Tuple[str, str, List[str], str]:
    """Execute the ingestion-stage subgraph."""
    start = ingestion_start()
    
    # Parallel downloads
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_resources = get_death_resource_list()
    thermal_json = get_thermal_json()
    
    # Process downloaded data
    nuclear_data = get_nuclear_data(nuclear_json)
    death_files = get_death_resources(death_resources)
    thermal_data = get_thermal_data(thermal_json)
    
    end = ingestion_end()
    
    # Set up dependencies
    city_geo >> end
    nuclear_data >> end
    death_files >> end
    thermal_data >> end
    
    return nuclear_data, thermal_data, death_files, city_geo


# Define the staging subgraph
@graph
def staging_pipeline(
    nuclear_data: str,
    thermal_data: str,
    death_files: List[str],
    city_geo: str
) -> Nothing:
    """Execute the staging-stage subgraph for transformation and persistence."""
    start = staging_start()
    
    # Clean power plant data
    nuclear_clean = import_nuclear_clean_data(nuclear_data)
    thermal_clean = import_thermal_clean_data(thermal_data)
    
    # Create tables
    create_plants_table = create_power_plants_table()
    create_deaths_table = create_death_table()
    
    # Process death data
    loaded_data = load_data_from_ingestion(death_files)
    cleansed_data = cleanse_death_data(loaded_data[0], city_geo)
    should_proceed = death_emptiness_check(cleansed_data)
    
    # Conditional death data persistence
    store_deaths = store_deaths_in_postgres.alias("store_deaths_conditional")
    clean_deaths = clean_tmp_death_files.alias("clean_deaths_conditional")
    
    # Process plant data
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    store_plants = store_plants_in_postgres(plant_sql)
    
    end = staging_end()
    
    # Set up dependencies
    start >> [nuclear_clean, thermal_clean, create_plants_table, create_deaths_table]
    nuclear_clean >> thermal_clean >> create_plants_table >> plant_sql >> store_plants >> end
    create_deaths_table >> loaded_data >> cleansed_data >> should_proceed
    should_proceed >> store_deaths >> clean_deaths >> end
    should_proceed >> end  # Skip path if not proceeding


# Main job
@job(resource_defs={"postgres": PostgreSQLResource, "redis": RedisResource})
def global_dag():
    """Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading."""
    start = start_global()
    
    # Execute ingestion pipeline
    nuclear_data, thermal_data, death_files, city_geo = ingestion_pipeline()
    
    # Execute staging pipeline
    staging_pipeline(nuclear_data, thermal_data, death_files, city_geo)
    
    end = end_global()
    
    # Set up top-level dependencies
    start >> ingestion_pipeline() >> staging_pipeline() >> end


if __name__ == "__main__":
    global_dag.execute_in_process()