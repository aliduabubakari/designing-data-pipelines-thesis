import os
import json
import requests
import pandas as pd
import subprocess
from typing import List, Dict, Any, Tuple
from pathlib import Path

from dagster import (
    op,
    job,
    Out,
    In,
    Nothing,
    OpExecutionContext,
    ConfigurableResource,
    ConfigurableIOManager,
    StringSource,
    IntSource,
    BoolSource,
    retry,
    AssetMaterialization,
    MetadataValue,
)


class PostgreSQLResource(ConfigurableResource):
    host: str = "localhost"
    port: int = 5432
    database: str = "postgres_default"
    username: str = "postgres"
    password: str = "postgres"

    def execute_query(self, query: str) -> None:
        import psycopg2
        conn = psycopg2.connect(
            host=self.host,
            port=self.port,
            database=self.database,
            user=self.username,
            password=self.password,
        )
        try:
            with conn.cursor() as cur:
                cur.execute(query)
            conn.commit()
        finally:
            conn.close()


class RedisResource(ConfigurableResource):
    host: str = "localhost"
    port: int = 6379
    db: int = 0

    def set_key(self, key: str, value: str) -> None:
        import redis
        r = redis.Redis(host=self.host, port=self.port, db=self.db)
        r.set(key, value)

    def get_key(self, key: str) -> str:
        import redis
        r = redis.Redis(host=self.host, port=self.port, db=self.db)
        return r.get(key).decode("utf-8") if r.get(key) else None

    def delete_key(self, key: str) -> None:
        import redis
        r = redis.Redis(host=self.host, port=self.port, db=self.db)
        r.delete(key)


# Global pipeline ops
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
@retry(max_retries=1, retry_delay_seconds=10)
def get_city_code_geo(context: OpExecutionContext) -> str:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "city_geo_loc.csv"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(response.text)
    
    context.log_event(
        AssetMaterialization(
            asset_key="city_geo_loc.csv",
            description="Downloaded city geographic location data",
            metadata={"file_path": str(output_path), "size": len(response.text)},
        )
    )
    
    return str(output_path)


@op
@retry(max_retries=1, retry_delay_seconds=10)
def get_nuclear_json(context: OpExecutionContext) -> str:
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "nuclear_plants.json"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(response.json(), f, indent=2)
    
    context.log_event(
        AssetMaterialization(
            asset_key="nuclear_plants.json",
            description="Downloaded nuclear plant metadata",
            metadata={"file_path": str(output_path)},
        )
    )
    
    return str(output_path)


@op
def get_nuclear_data(context: OpExecutionContext, nuclear_json_path: str) -> str:
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, "r") as f:
        metadata = json.load(f)
    
    # Find the CSV resource in the metadata
    csv_url = None
    for resource in metadata.get("resources", []):
        if resource.get("format") == "csv" and "nuclear" in resource.get("name", "").lower():
            csv_url = resource.get("url")
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear metadata")
    
    output_dir = Path("dags/data/ingestion")
    output_path = output_dir / "nuclear.csv"
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(response.text)
    
    context.log_event(
        AssetMaterialization(
            asset_key="nuclear.csv",
            description="Extracted nuclear plant CSV data",
            metadata={"file_path": str(output_path)},
        )
    )
    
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
    
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(response.json(), f, indent=2)
    
    context.log_event(
        AssetMaterialization(
            asset_key="death_resources.json",
            description="Fetched death-data resource list",
            metadata={"file_path": str(output_path)},
        )
    )
    
    return str(output_path)


@op
def get_death_resources(context: OpExecutionContext, death_resources_path: str) -> List[str]:
    """Download death-data files from the resource list."""
    with open(death_resources_path, "r") as f:
        resources = json.load(f)
    
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    downloaded_files = []
    
    max_resources = 5
    for i, resource in enumerate(resources.get("resources", [])[:max_resources]):
        if resource.get("format") == "txt":
            url = resource.get("url")
            if url:
                filename = f"death_{i}.txt"
                output_path = output_dir / filename
                
                response = requests.get(url)
                response.raise_for_status()
                
                with open(output_path, "w", encoding="utf-8") as f:
                    f.write(response.text)
                
                downloaded_files.append(str(output_path))
                context.log.info(f"Downloaded {filename}")
    
    context.log_event(
        AssetMaterialization(
            asset_key="death_files",
            description="Downloaded death data files",
            metadata={"file_count": len(downloaded_files)},
        )
    )
    
    return downloaded_files


@op
@retry(max_retries=1, retry_delay_seconds=10)
def get_thermal_json(context: OpExecutionContext) -> str:
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "thermal_plants.json"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(response.json(), f, indent=2)
    
    context.log_event(
        AssetMaterialization(
            asset_key="thermal_plants.json",
            description="Downloaded thermal plant metadata",
            metadata={"file_path": str(output_path)},
        )
    )
    
    return str(output_path)


@op
def get_thermal_data(context: OpExecutionContext, thermal_json_path: str) -> str:
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, "r") as f:
        metadata = json.load(f)
    
    # Find the CSV resource in the metadata
    csv_url = None
    for resource in metadata.get("resources", []):
        if resource.get("format") == "csv" and "thermal" in resource.get("name", "").lower():
            csv_url = resource.get("url")
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in thermal metadata")
    
    output_dir = Path("dags/data/ingestion")
    output_path = output_dir / "thermal_plants_.csv"
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(response.text)
    
    context.log_event(
        AssetMaterialization(
            asset_key="thermal_plants_.csv",
            description="Extracted thermal plant CSV data",
            metadata={"file_path": str(output_path)},
        )
    )
    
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
    df.columns = [col.lower().replace(" ", "_") for col in df.columns]
    
    output_dir = Path("dags/data/staging")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "nuclear_clean_datas.csv"
    
    df.to_csv(output_path, index=False)
    
    context.log_event(
        AssetMaterialization(
            asset_key="nuclear_clean_datas.csv",
            description="Cleaned nuclear plant data",
            metadata={"file_path": str(output_path), "rows": len(df)},
        )
    )
    
    return str(output_path)


@op
def import_thermal_clean_data(context: OpExecutionContext, thermal_csv_path: str) -> str:
    """Clean and transform thermal plant data."""
    df = pd.read_csv(thermal_csv_path)
    
    # Basic cleaning - remove nulls and standardize columns
    df = df.dropna()
    df.columns = [col.lower().replace(" ", "_") for col in df.columns]
    
    output_dir = Path("dags/data/staging")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "thermal_plants_clean.csv"
    
    df.to_csv(output_path, index=False)
    
    context.log_event(
        AssetMaterialization(
            asset_key="thermal_plants_clean.csv",
            description="Cleaned thermal plant data",
            metadata={"file_path": str(output_path), "rows": len(df)},
        )
    )
    
    return str(output_path)


@op
def create_power_plants_table(postgres: PostgreSQLResource) -> Nothing:
    """Create the power plants table."""
    create_sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity FLOAT,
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
        first_name VARCHAR(100),
        last_name VARCHAR(100),
        death_date DATE,
        city VARCHAR(100),
        department VARCHAR(50),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    postgres.execute_query(create_sql)
    return Nothing


@op
def load_data_from_ingestion(
    context: OpExecutionContext, death_files: List[str], redis: RedisResource
) -> Tuple[str, str]:
    """Load death-data files and track imports in Redis."""
    all_data = []
    for file_path in death_files:
        with open(file_path, "r", encoding="utf-8") as f:
            all_data.extend(f.readlines())
    
    # Store raw data in Redis
    redis.set_key("death_raw", "\n".join(all_data))
    redis.set_key("imported_death_files", ",".join(death_files))
    
    context.log.info(f"Loaded {len(death_files)} death files into Redis")
    
    return ("death_raw", "imported_death_files")


@op
def cleanse_death_data(
    context: OpExecutionContext, city_geo_path: str, redis: RedisResource
) -> str:
    """Process raw death data and generate SQL insertion statements."""
    raw_data = redis.get_key("death_raw")
    
    # Load city geo data for lookup
    city_df = pd.read_csv(city_geo_path)
    
    # Process death records (simplified example)
    lines = raw_data.split("\n")
    insert_statements = []
    
    for line in lines:
        if line.strip():
            # Parse and cleanse the death record
            parts = line.split(";")
            if len(parts) >= 3:
                first_name = parts[0].strip()
                last_name = parts[1].strip()
                death_date = parts[2].strip()
                
                # Generate INSERT statement
                stmt = f"INSERT INTO deaths (first_name, last_name, death_date) VALUES ('{first_name}', '{last_name}', '{death_date}');"
                insert_statements.append(stmt)
    
    output_dir = Path("dags/sql/tmp")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "death_insert.sql"
    
    with open(output_path, "w") as f:
        f.write("\n".join(insert_statements))
    
    context.log_event(
        AssetMaterialization(
            asset_key="death_insert.sql",
            description="Generated death data SQL insert statements",
            metadata={"file_path": str(output_path), "statements": len(insert_statements)},
        )
    )
    
    return str(output_path)


@op
def death_emptiness_check(context: OpExecutionContext, death_insert_path: str) -> bool:
    """Decide whether death-data persistence should proceed."""
    with open(death_insert_path, "r") as f:
        content = f.read().strip()
    
    should_proceed = bool(content)
    context.log.info(f"Death data emptiness check: proceed={should_proceed}")
    
    return should_proceed


@op
def store_deaths_in_postgres(postgres: PostgreSQLResource, death_insert_path: str) -> Nothing:
    """Insert death data into PostgreSQL."""
    with open(death_insert_path, "r") as f:
        sql_statements = f.read()
    
    postgres.execute_query(sql_statements)
    return Nothing


@op
def clean_tmp_death_files(redis: RedisResource, death_insert_path: str) -> Nothing:
    """Clean temporary death-data artifacts."""
    redis.delete_key("death_raw")
    redis.delete_key("imported_death_files")
    
    if os.path.exists(death_insert_path):
        os.remove(death_insert_path)
    
    return Nothing


@op
def create_plant_persist_sql_query(
    context: OpExecutionContext, nuclear_clean_path: str, thermal_clean_path: str
) -> str:
    """Generate SQL insertion statements for plant data."""
    nuclear_df = pd.read_csv(nuclear_clean_path)
    thermal_df = pd.read_csv(thermal_clean_path)
    
    insert_statements = []
    
    # Process nuclear plants
    for _, row in nuclear_df.iterrows():
        stmt = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', '')}', 'nuclear', {row.get('capacity', 0)}, '{row.get('location', '')}');"
        insert_statements.append(stmt)
    
    # Process thermal plants
    for _, row in thermal_df.iterrows():
        stmt = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{row.get('name', '')}', 'thermal', {row.get('capacity', 0)}, '{row.get('location', '')}');"
        insert_statements.append(stmt)
    
    output_dir = Path("dags/sql/tmp")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "plant_insert.sql"
    
    with open(output_path, "w") as f:
        f.write("\n".join(insert_statements))
    
    context.log_event(
        AssetMaterialization(
            asset_key="plant_insert.sql",
            description="Generated plant data SQL insert statements",
            metadata={"file_path": str(output_path), "statements": len(insert_statements)},
        )
    )
    
    return str(output_path)


@op
def store_plants_in_postgres(postgres: PostgreSQLResource, plant_insert_path: str) -> Nothing:
    """Insert plant data into PostgreSQL."""
    with open(plant_insert_path, "r") as f:
        sql_statements = f.read()
    
    postgres.execute_query(sql_statements)
    return Nothing


@op
def staging_end() -> Nothing:
    """End the staging stage."""
    return Nothing


# Define the main job
@job(resource_defs={"postgres": PostgreSQLResource, "redis": RedisResource})
def global_dag():
    """Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading."""
    
    # Global flow
    start = start_global()
    
    # Ingestion stage
    ingest_start = ingestion_start()
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resource_list()
    death_files = get_death_resources(death_resources)
    thermal_json = get_thermal_json()
    thermal_data = get_thermal_data(thermal_json)
    ingest_end = ingestion_end()
    
    # Ingestion dependencies
    ingest_start >> [city_geo, nuclear_json, death_resources, thermal_json]
    nuclear_json >> nuclear_data
    death_resources >> death_files
    thermal_json >> thermal_data
    [nuclear_data, death_files, thermal_data, city_geo] >> ingest_end
    
    # Staging stage
    stage_start = staging_start()
    nuclear_clean = import_nuclear_clean_data(nuclear_data)
    thermal_clean = import_thermal_clean_data(thermal_data)
    create_plants_table = create_power_plants_table()
    create_deaths_table = create_death_table()
    load_deaths = load_data_from_ingestion(death_files)
    cleanse_deaths = cleanse_death_data(city_geo)
    death_check = death_emptiness_check(cleanse_deaths)
    store_deaths = store_deaths_in_postgres(death_check)
    clean_deaths = clean_tmp_death_files(death_check)
    plant_sql = create_plant_persist_sql_query(nuclear_clean, thermal_clean)
    store_plants = store_plants_in_postgres(plant_sql)
    stage_end = staging_end()
    
    # Staging dependencies
    stage_start >> [nuclear_clean, create_plants_table, create_deaths_table]
    nuclear_clean >> thermal_clean
    thermal_clean >> create_plants_table
    create_plants_table >> plant_sql
    plant_sql >> store_plants
    store_plants >> stage_end
    
    create_deaths_table >> load_deaths
    load_deaths >> cleanse_deaths
    cleanse_deaths >> death_check
    death_check >> [store_deaths, stage_end]
    store_deaths >> clean_deaths
    clean_deaths >> stage_end
    
    # Connect stages
    start >> ingest_start
    ingest_end >> stage_start
    stage_end >> end_global()


if __name__ == "__main__":
    global_dag.execute_in_process()