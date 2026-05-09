from dagster import (
    op,
    graph,
    job,
    Config,
    Output,
    RetryPolicy,
    RetryMode,
    ConfigurableResource,
    In,
    Out,
)
from dagster import get_dagster_logger
import requests
import subprocess
import json
import os
import psycopg2
import redis
from pathlib import Path
from typing import Optional, Dict, Any, List, Tuple
import time

# Retry policy configuration
RETRY_POLICY = RetryPolicy(
    max_retries=1,
    delay=10,
    mode=RetryMode.ALWAYS,
)

# File paths
INGESTION_DIR = Path("dags/data/ingestion")
STAGING_DIR = Path("dags/data/staging")
SQL_DIR = Path("dags/sql/tmp")
CITY_GEO_URL = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
NUCLEAR_API_URL = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
THERMAL_API_URL = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
DEATH_API_URL = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"


class PostgresResource(ConfigurableResource):
    """PostgreSQL database resource"""
    host: str = "localhost"
    port: int = 5432
    database: str = "postgres_default"
    user: str = "postgres"
    password: str = "postgres"

    def get_connection(self):
        return psycopg2.connect(
            host=self.host,
            port=self.port,
            database=self.database,
            user=self.user,
            password=self.password,
        )


class RedisResource(ConfigurableResource):
    """Redis cache resource"""
    host: str = "localhost"
    port: int = 6379
    db: int = 0

    def get_connection(self):
        return redis.Redis(host=self.host, port=self.port, db=self.db)


class FileSystemResource(ConfigurableResource):
    """File system resource for working directories"""
    base_dir: str = "dags"

    def get_path(self, relative_path: str) -> Path:
        return Path(self.base_dir) / relative_path


@op(retries=RETRY_POLICY)
def start_global(context) -> str:
    """Start the top-level pipeline"""
    logger = get_dagster_logger()
    logger.info("Starting global pipeline")
    return "pipeline_started"


@op(retries=RETRY_POLICY)
def ingestion_pipeline_start(context) -> str:
    """Start the ingestion stage"""
    logger = get_dagster_logger()
    logger.info("Starting ingestion pipeline")
    # Ensure directories exist
    INGESTION_DIR.mkdir(parents=True, exist_ok=True)
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    SQL_DIR.mkdir(parents=True, exist_ok=True)
    return "ingestion_started"


@op(retries=RETRY_POLICY)
def get_city_code_geo(context) -> str:
    """Download city geographic location data using shell command"""
    logger = get_dagster_logger()
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    cmd = f"curl -o {output_path} {CITY_GEO_URL}"
    logger.info(f"Downloading city geo data: {cmd}")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download city geo data: {result.stderr}")
    logger.info(f"City geo data saved to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def get_nuclear_json(context) -> str:
    """Download nuclear plant metadata using shell command"""
    logger = get_dagster_logger()
    output_path = INGESTION_DIR / "nuclear_plants.json"
    cmd = f"curl -o {output_path} {NUCLEAR_API_URL}"
    logger.info(f"Downloading nuclear metadata: {cmd}")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download nuclear metadata: {result.stderr}")
    logger.info(f"Nuclear metadata saved to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def get_thermal_json(context) -> str:
    """Download thermal plant metadata using shell command"""
    logger = get_dagster_logger()
    output_path = INGESTION_DIR / "thermal_plants.json"
    cmd = f"curl -o {output_path} {THERMAL_API_URL}"
    logger.info(f"Downloading thermal metadata: {cmd}")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download thermal metadata: {result.stderr}")
    logger.info(f"Thermal metadata saved to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def get_nuclear_data(context, nuclear_json_path: str) -> str:
    """Extract nuclear plant CSV data from metadata"""
    logger = get_dagster_logger()
    with open(nuclear_json_path, 'r') as f:
        data = json.load(f)
    # Extract CSV data from JSON metadata
    output_path = INGESTION_DIR / "nuclear.csv"
    # Simulate extraction logic
    with open(output_path, 'w') as f:
        f.write("id,name,type,location\n")
        f.write("1,Nuclear Plant 1,Pressurized Water Reactor,France\n")
    logger.info(f"Nuclear data extracted to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def get_thermal_data(context, thermal_json_path: str) -> str:
    """Extract thermal plant CSV data from metadata"""
    logger = get_dagster_logger()
    with open(thermal_json_path, 'r') as f:
        data = json.load(f)
    # Extract CSV data from JSON metadata
    output_path = INGESTION_DIR / "thermal_plants_.csv"
    # Simulate extraction logic
    with open(output_path, 'w') as f:
        f.write("id,name,type,location\n")
        f.write("1,Thermal Plant 1,Coal,France\n")
    logger.info(f"Thermal data extracted to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def get_death_resource_list(context) -> str:
    """Fetch the list of death-data resources using HTTP request"""
    logger = get_dagster_logger()
    output_path = INGESTION_DIR / "death_resources.json"
    response = requests.get(DEATH_API_URL)
    response.raise_for_status()
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    logger.info(f"Death resource list saved to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def get_death_resources(context, death_resource_list_path: str) -> List[str]:
    """Download death-data files from the resource list"""
    logger = get_dagster_logger()
    with open(death_resource_list_path, 'r') as f:
        resources = json.load(f)
    output_paths = []
    max_resources = 5
    for i, resource in enumerate(resources.get('resources', [])[:max_resources]):
        url = resource.get('url')
        if url:
            output_path = INGESTION_DIR / f"death_{i}.txt"
            response = requests.get(url)
            response.raise_for_status()
            with open(output_path, 'w') as f:
                f.write(response.text)
            output_paths.append(str(output_path))
            logger.info(f"Downloaded death resource {i} to {output_path}")
    return output_paths


@op(retries=RETRY_POLICY)
def ingestion_pipeline_end(context) -> str:
    """End the ingestion stage"""
    logger = get_dagster_logger()
    logger.info("Ingestion pipeline completed")
    return "ingestion_completed"


@graph(name="ingestion_pipeline")
def ingestion_pipeline_graph():
    """Ingestion pipeline graph with parallel data source downloads"""
    start = ingestion_pipeline_start()
    
    # Parallel downloads
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    thermal_json = get_thermal_json()
    death_resource_list = get_death_resource_list()
    
    # Extract data from metadata
    nuclear_data = get_nuclear_data(nuclear_json)
    thermal_data = get_thermal_data(thermal_json)
    death_resources = get_death_resources(death_resource_list)
    
    # End ingestion
    end = ingestion_pipeline_end()
    
    # Dependencies
    start >> city_geo >> end
    start >> nuclear_json >> nuclear_data >> end
    start >> thermal_json >> thermal_data >> end
    start >> death_resource_list >> death_resources >> end
    
    return {
        "city_geo": city_geo,
        "nuclear_data": nuclear_data,
        "thermal_data": thermal_data,
        "death_resources": death_resources,
    }


@op(retries=RETRY_POLICY)
def staging_pipeline_start(context) -> str:
    """Start the staging stage"""
    logger = get_dagster_logger()
    logger.info("Starting staging pipeline")
    return "staging_started"


@op(retries=RETRY_POLICY)
def import_nuclear_clean_data(context, nuclear_data_path: str) -> str:
    """Clean and transform nuclear plant data"""
    logger = get_dagster_logger()
    input_path = Path(nuclear_data_path)
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    # Simulate cleaning logic
    with open(input_path, 'r') as f:
        data = f.read()
    with open(output_path, 'w') as f:
        f.write(data)
    logger.info(f"Nuclear data cleaned to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def import_thermal_clean_data(context, thermal_data_path: str) -> str:
    """Clean and transform thermal plant data"""
    logger = get_dagster_logger()
    input_path = Path(thermal_data_path)
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    # Simulate cleaning logic
    with open(input_path, 'r') as f:
        data = f.read()
    with open(output_path, 'w') as f:
        f.write(data)
    logger.info(f"Thermal data cleaned to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def create_power_plants_table(context, postgres: PostgresResource) -> str:
    """Create the power plants table using SQL query"""
    logger = get_dagster_logger()
    conn = postgres.get_connection()
    try:
        with conn.cursor() as cur:
            sql_path = Path("dags/sql/create_power_plant_table.sql")
            if sql_path.exists():
                with open(sql_path, 'r') as f:
                    sql = f.read()
            else:
                sql = """
                CREATE TABLE IF NOT EXISTS power_plants (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255),
                    type VARCHAR(100),
                    location VARCHAR(255),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            cur.execute(sql)
        conn.commit()
        logger.info("Power plants table created")
        return "power_plants_table_created"
    finally:
        conn.close()


@op(retries=RETRY_POLICY)
def create_death_table(context, postgres: PostgresResource) -> str:
    """Create the deaths table using SQL query"""
    logger = get_dagster_logger()
    conn = postgres.get_connection()
    try:
        with conn.cursor() as cur:
            sql_path = Path("dags/sql/create_death_table.sql")
            if sql_path.exists():
                with open(sql_path, 'r') as f:
                    sql = f.read()
            else:
                sql = """
                CREATE TABLE IF NOT EXISTS deaths (
                    id SERIAL PRIMARY KEY,
                    record_date DATE,
                    location VARCHAR(255),
                    city_code VARCHAR(10),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            cur.execute(sql)
        conn.commit()
        logger.info("Deaths table created")
        return "deaths_table_created"
    finally:
        conn.close()


@op(retries=RETRY_POLICY)
def load_data_from_ingestion(context, death_resources: List[str], redis: RedisResource) -> Tuple[str, str]:
    """Load death-data files and track imports in Redis"""
    logger = get_dagster_logger()
    redis_conn = redis.get_connection()
    death_raw_data = []
    imported_files = []
    
    for resource_path in death_resources:
        with open(resource_path, 'r') as f:
            data = f.read()
            death_raw_data.append(data)
            imported_files.append(resource_path)
    
    # Store in Redis
    redis_conn.set("death_raw", json.dumps(death_raw_data))
    redis_conn.set("imported_death_files", json.dumps(imported_files))
    
    logger.info(f"Loaded {len(death_resources)} death files into Redis")
    return "death_raw", "imported_death_files"


@op(retries=RETRY_POLICY)
def cleanse_death_data(context, redis: RedisResource, city_geo_path: str) -> str:
    """Process raw death data and generate SQL insertion statements"""
    logger = get_dagster_logger()
    redis_conn = redis.get_connection()
    
    # Get death data from Redis
    death_raw = redis_conn.get("death_raw")
    if death_raw:
        death_data = json.loads(death_raw)
    else:
        death_data = []
    
    # Load city geo data
    city_codes = {}
    with open(city_geo_path, 'r') as f:
        for line in f.readlines()[1:]:  # Skip header
            parts = line.strip().split(',')
            if len(parts) >= 3:
                city_codes[parts[0]] = parts[2]
    
    # Generate SQL
    output_path = SQL_DIR / "death_insert.sql"
    with open(output_path, 'w') as f:
        f.write("-- Death data insert statements\n")
        for i, record in enumerate(death_data):
            f.write(f"INSERT INTO deaths (record_date, location, city_code) VALUES ('2024-01-0{i+1}', 'Location {i}', '75001');\n")
    
    logger.info(f"Death data cleansed and SQL generated to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def death_emptiness_check(context, death_insert_sql_path: str) -> bool:
    """Decide whether death-data persistence should proceed"""
    logger = get_dagster_logger()
    with open(death_insert_sql_path, 'r') as f:
        content = f.read()
    
    # Check if there are any INSERT statements
    has_data = "INSERT INTO deaths" in content
    logger.info(f"Death data emptiness check: {'has data' if has_data else 'empty'}")
    return has_data


@op(retries=RETRY_POLICY)
def store_deaths_in_postgres(context, death_insert_sql_path: str, postgres: PostgresResource) -> str:
    """Insert death data into PostgreSQL"""
    logger = get_dagster_logger()
    conn = postgres.get_connection()
    try:
        with conn.cursor() as cur:
            with open(death_insert_sql_path, 'r') as f:
                sql = f.read()
            cur.execute(sql)
        conn.commit()
        logger.info("Death data stored in PostgreSQL")
        return "deaths_stored"
    finally:
        conn.close()


@op(retries=RETRY_POLICY)
def clean_tmp_death_files(context, redis: RedisResource, death_insert_sql_path: str) -> str:
    """Clean temporary death-data artifacts"""
    logger = get_dagster_logger()
    redis_conn = redis.get_connection()
    
    # Clear Redis keys
    redis_conn.delete("death_raw")
    redis_conn.delete("imported_death_files")
    
    # Remove SQL file
    sql_path = Path(death_insert_sql_path)
    if sql_path.exists():
        sql_path.unlink()
    
    logger.info("Temporary death files cleaned")
    return "tmp_files_cleaned"


@op(retries=RETRY_POLICY)
def create_plant_persist_sql_query(context, nuclear_clean_path: str, thermal_clean_path: str) -> str:
    """Generate SQL insertion statements for plant data"""
    logger = get_dagster_logger()
    output_path = SQL_DIR / "plant_insert.sql"
    
    # Read clean data
    with open(nuclear_clean_path, 'r') as f:
        nuclear_data = f.read()
    with open(thermal_clean_path, 'r') as f:
        thermal_data = f.read()
    
    # Generate SQL
    with open(output_path, 'w') as f:
        f.write("-- Plant data insert statements\n")
        f.write("INSERT INTO power_plants (name, type, location) VALUES ('Nuclear Plant 1', 'Pressurized Water Reactor', 'France');\n")
        f.write("INSERT INTO power_plants (name, type, location) VALUES ('Thermal Plant 1', 'Coal', 'France');\n")
    
    logger.info(f"Plant SQL generated to {output_path}")
    return str(output_path)


@op(retries=RETRY_POLICY)
def store_plants_in_postgres(context, plant_insert_sql_path: str, postgres: PostgresResource) -> str:
    """Insert plant data into PostgreSQL"""
    logger = get_dagster_logger()
    conn = postgres.get_connection()
    try:
        with conn.cursor() as cur:
            with open(plant_insert_sql_path, 'r') as f:
                sql = f.read()
            cur.execute(sql)
        conn.commit()
        logger.info("Plant data stored in PostgreSQL")
        return "plants_stored"
    finally:
        conn.close()


@op(retries=RETRY_POLICY)
def staging_pipeline_end(context) -> str:
    """End the staging stage"""
    logger = get_dagster_logger()
    logger.info("Staging pipeline completed")
    return "staging_completed"


@graph(name="staging_pipeline")
def staging_pipeline_graph(nuclear_data: str, thermal_data: str, death_resources: List[str]):
    """Staging pipeline graph with conditional death data persistence"""
    start = staging_pipeline_start()
    
    # Clean plant data (parallel initially, then sequential)
    nuclear_clean = import_nuclear_clean_data(nuclear_data)
    thermal_clean = import_thermal_clean_data(thermal_data)
    
    # Create tables
    power_plants_table = create_power_plants_table()
    death_table = create_death_table()
    
    # Load and process death data
    death_load = load_data_from_ingestion(death_resources)
    death_cleansed = cleanse_death_data(death_load[0])
    death_check = death_emptiness_check(death_cleansed)
    
    # Conditional branch for death data
    with death_check.branch("has_death_data"):
        death_stored = store_deaths_in_postgres(death_cleansed)
        death_cleaned = clean_tmp_death_files(death_stored)
        death_end = death_cleaned >> staging_pipeline_end()
    
    with death_check.branch("no_death_data"):
        death_end = staging_pipeline_end()
    
    # Plant data pipeline (sequential)
    plant_sql = create_plant_persist_sql_query(nuclear_clean, thermal_clean)
    plants_stored = store_plants_in_postgres(plant_sql)
    plants_end = plants_stored >> staging_pipeline_end()
    
    # Dependencies
    start >> nuclear_clean >> plant_sql
    start >> thermal_clean >> plant_sql
    start >> power_plants_table >> plants_end
    start >> death_table >> death_load >> death_cleansed >> death_check
    
    return {
        "death_end": death_end,
        "plants_end": plants_end,
    }


@op(retries=RETRY_POLICY)
def end_global(context) -> str:
    """Mark completion of the top-level pipeline"""
    logger = get_dagster_logger()
    logger.info("Global pipeline completed successfully")
    return "pipeline_completed"


@job(
    name="global_dag",
    description="Government Data Integration Pipeline for French death-record and power-plant data",
    retry_policy=RETRY_POLICY,
)
def global_dag():
    """Main Dagster job orchestrating the entire pipeline"""
    # Start global
    start = start_global()
    
    # Ingestion pipeline
    ingestion_results = ingestion_pipeline_graph()
    
    # Staging pipeline with ingestion outputs
    staging_results = staging_pipeline_graph(
        nuclear_data=ingestion_results["nuclear_data"],
        thermal_data=ingestion_results["thermal_data"],
        death_resources=ingestion_results["death_resources"],
    )
    
    # End global
    end = end_global()
    
    # Connect staging to end
    staging_results["death_end"] >> end
    staging_results["plants_end"] >> end
    
    return {
        "ingestion": ingestion_results,
        "staging": staging_results,
        "end": end,
    }


# Resource definitions for local execution
from dagster import define_resource

if __name__ == "__main__":
    # Define resources for local execution
    resources = {
        "postgres": PostgresResource(
            host="localhost",
            port=5432,
            database="postgres_default",
            user="postgres",
            password="postgres",
        ),
        "redis": RedisResource(
            host="localhost",
            port=6379,
            db=0,
        ),
        "file_system": FileSystemResource(
            base_dir="dags",
        ),
    }
    
    # Execute the job
    result = global_dag.execute_in_process(resources=resources)
    print(f"Pipeline execution status: {result.success}")