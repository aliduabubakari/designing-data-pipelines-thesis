import os
import json
import subprocess
import glob
import shutil
from typing import List, Dict, Any, Optional
from dagster import (
    op, job, graph, OpExecutionContext, Out, Output,
    Definitions, resource, RetryPolicy, ResourceDefinition,
    Nothing
)
import requests


# Resource definitions
class PostgresResource:
    """Minimal PostgreSQL resource stub."""
    
    def __init__(self, connection_string: str = "postgresql://postgres:postgres@localhost:5432/gov_data"):
        self.connection_string = connection_string
    
    def execute_sql(self, sql: str) -> None:
        # Stub implementation - in production use psycopg2
        print(f"[Postgres] Executing SQL: {sql[:200]}...")
    
    def execute_sql_file(self, filepath: str) -> None:
        if os.path.exists(filepath):
            with open(filepath, 'r') as f:
                sql = f.read()
            self.execute_sql(sql)
        else:
            print(f"[Postgres] SQL file not found: {filepath}")


class RedisResource:
    """Minimal Redis resource stub."""
    
    def __init__(self, host: str = "localhost", port: int = 6379):
        self.host = host
        self.port = port
        self._data: Dict[str, str] = {}
    
    def set(self, key: str, value: str) -> None:
        self._data[key] = value
        print(f"[Redis] Set key: {key}")
    
    def get(self, key: str) -> Optional[str]:
        return self._data.get(key)
    
    def delete(self, key: str) -> None:
        if key in self._data:
            del self._data[key]
            print(f"[Redis] Deleted key: {key}")


@resource
def postgres_resource(context) -> PostgresResource:
    return PostgresResource()


@resource
def redis_resource(context) -> RedisResource:
    return RedisResource()


# Constants
BASE_DIR = "dags"
DATA_INGESTION_DIR = os.path.join(BASE_DIR, "data", "ingestion")
DATA_STAGING_DIR = os.path.join(BASE_DIR, "data", "staging")
SQL_DIR = os.path.join(BASE_DIR, "sql")
SQL_TMP_DIR = os.path.join(BASE_DIR, "sql", "tmp")

DATA_GOUV_API = "https://www.data.gouv.fr/api/1/datasets/"


def ensure_directories():
    """Ensure all required directories exist."""
    for dir_path in [DATA_INGESTION_DIR, DATA_STAGING_DIR, SQL_DIR, SQL_TMP_DIR]:
        os.makedirs(dir_path, exist_ok=True)


# =============================================================================
# Ingestion Pipeline Ops
# =============================================================================

@op
def start_ingestion(context: OpExecutionContext) -> Nothing:
    """Start the ingestion stage."""
    context.log.info("Starting ingestion pipeline")
    ensure_directories()


@op(
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_city_code_geo(context: OpExecutionContext, start: Nothing) -> str:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = os.path.join(DATA_INGESTION_DIR, "city_geo_loc.csv")
    
    context.log.info(f"Downloading city geo data from {url}")
    
    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(response.text)
        context.log.info(f"Saved city geo data to {output_path}")
    except Exception as e:
        context.log.error(f"Failed to download city geo data: {e}")
        # Create empty file as fallback
        with open(output_path, 'w') as f:
            f.write("commune,departement,region\n")
    
    return output_path


@op(
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_nuclear_json(context: OpExecutionContext, start: Nothing) -> str:
    """Download nuclear plant metadata."""
    url = f"{DATA_GOUV_API}63587afc1e8e90e9ce487174/"
    output_path = os.path.join(DATA_INGESTION_DIR, "nuclear_plants.json")
    
    context.log.info(f"Downloading nuclear plant metadata from {url}")
    
    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(response.json(), f, indent=2)
        context.log.info(f"Saved nuclear metadata to {output_path}")
    except Exception as e:
        context.log.error(f"Failed to download nuclear metadata: {e}")
        with open(output_path, 'w') as f:
            json.dump({"resources": []}, f)
    
    return output_path


@op
def get_nuclear_data(context: OpExecutionContext, nuclear_json_path: str) -> str:
    """Extract nuclear plant CSV data from metadata."""
    output_path = os.path.join(DATA_INGESTION_DIR, "nuclear.csv")
    
    context.log.info(f"Extracting nuclear data from {nuclear_json_path}")
    
    try:
        with open(nuclear_json_path, 'r') as f:
            metadata = json.load(f)
        
        # Find CSV resource URL from metadata
        resources = metadata.get("resources", [])
        csv_url = None
        for resource in resources:
            if resource.get("format", "").lower() == "csv":
                csv_url = resource.get("url")
                break
        
        if csv_url:
            response = requests.get(csv_url, timeout=60)
            response.raise_for_status()
            with open(output_path, 'w', encoding='utf-8') as f:
                f.write(response.text)
            context.log.info(f"Saved nuclear CSV to {output_path}")
        else:
            context.log.warning("No CSV resource found in nuclear metadata")
            with open(output_path, 'w') as f:
                f.write("name,capacity,location\n")
    except Exception as e:
        context.log.error(f"Failed to extract nuclear data: {e}")
        with open(output_path, 'w') as f:
            f.write("name,capacity,location\n")
    
    return output_path


@op(
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_death_resource_list(context: OpExecutionContext, start: Nothing) -> str:
    """Fetch the list of death-data resources."""
    url = f"{DATA_GOUV_API}5de8f397634f4164071119c5"
    output_path = os.path.join(DATA_INGESTION_DIR, "death_resources.json")
    
    context.log.info(f"Fetching death resource list from {url}")
    
    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(response.json(), f, indent=2)
        context.log.info(f"Saved death resource list to {output_path}")
    except Exception as e:
        context.log.error(f"Failed to fetch death resource list: {e}")
        with open(output_path, 'w') as f:
            json.dump({"resources": []}, f)
    
    return output_path


@op
def get_death_resources(context: OpExecutionContext, death_resources_path: str) -> List[str]:
    """Download death-data files from the resource list."""
    max_resources = 5
    downloaded_files = []
    
    context.log.info(f"Processing death resources from {death_resources_path}")
    
    try:
        with open(death_resources_path, 'r') as f:
            data = json.load(f)
        
        resources = data.get("resources", [])[:max_resources]
        
        for i, resource in enumerate(resources):
            url = resource.get("url")
            if not url:
                continue
            
            filename = f"death_{i}.txt"
            output_path = os.path.join(DATA_INGESTION_DIR, filename)
            
            try:
                response = requests.get(url, timeout=60)
                response.raise_for_status()
                with open(output_path, 'w', encoding='utf-8') as f:
                    f.write(response.text)
                downloaded_files.append(output_path)
                context.log.info(f"Downloaded {filename}")
            except Exception as e:
                context.log.warning(f"Failed to download death resource {i}: {e}")
                
    except Exception as e:
        context.log.error(f"Failed to process death resources: {e}")
    
    return downloaded_files


@op(
    retry_policy=RetryPolicy(max_retries=1, delay=10),
)
def get_thermal_json(context: OpExecutionContext, start: Nothing) -> str:
    """Download thermal plant metadata."""
    url = f"{DATA_GOUV_API}63587afb1cc488641390f68e/"
    output_path = os.path.join(DATA_INGESTION_DIR, "thermal_plants.json")
    
    context.log.info(f"Downloading thermal plant metadata from {url}")
    
    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(response.json(), f, indent=2)
        context.log.info(f"Saved thermal metadata to {output_path}")
    except Exception as e:
        context.log.error(f"Failed to download thermal metadata: {e}")
        with open(output_path, 'w') as f:
            json.dump({"resources": []}, f)
    
    return output_path


@op
def get_thermal_data(context: OpExecutionContext, thermal_json_path: str) -> str:
    """Extract thermal plant CSV data from metadata."""
    output_path = os.path.join(DATA_INGESTION_DIR, "thermal_plants_.csv")
    
    context.log.info(f"Extracting thermal data from {thermal_json_path}")
    
    try:
        with open(thermal_json_path, 'r') as f:
            metadata = json.load(f)
        
        resources = metadata.get("resources", [])
        csv_url = None
        for resource in resources:
            if resource.get("format", "").lower() == "csv":
                csv_url = resource.get("url")
                break
        
        if csv_url:
            response = requests.get(csv_url, timeout=60)
            response.raise_for_status()
            with open(output_path, 'w', encoding='utf-8') as f:
                f.write(response.text)
            context.log.info(f"Saved thermal CSV to {output_path}")
        else:
            context.log.warning("No CSV resource found in thermal metadata")
            with open(output_path, 'w') as f:
                f.write("name,capacity,location\n")
    except Exception as e:
        context.log.error(f"Failed to extract thermal data: {e}")
        with open(output_path, 'w') as f:
            f.write("name,capacity,location\n")
    
    return output_path


@op
def end_ingestion(
    context: OpExecutionContext,
    city_geo: str,
    nuclear_data: str,
    death_resources: List[str],
    thermal_data: str,
) -> Nothing:
    """End the ingestion stage."""
    context.log.info("Ingestion pipeline completed")
    context.log.info(f"City geo data: {city_geo}")
    context.log.info(f"Nuclear data: {nuclear_data}")
    context.log.info(f"Death files: {len(death_resources)} files")
    context.log.info(f"Thermal data: {thermal_data}")


# =============================================================================
# Ingestion Pipeline Graph
# =============================================================================

@graph
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    start = start_ingestion()
    
    # Parallel downloads
    city_geo = get_city_code_geo(start)
    nuclear_json = get_nuclear_json(start)
    death_resource_list = get_death_resource_list(start)
    thermal_json = get_thermal_json(start)
    
    # Process downloaded metadata
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_resource_list)
    thermal_data = get_thermal_data(thermal_json)
    
    # End stage - all inputs must complete
    end_ingestion(city_geo, nuclear_data, death_resources, thermal_data)


# =============================================================================
# Staging Pipeline Ops
# =============================================================================

@op
def start_staging(context: OpExecutionContext) -> Nothing:
    """Start the staging stage."""
    context.log.info("Starting staging pipeline")
    ensure_directories()


@op
def import_nuclear_clean_data(context: OpExecutionContext, start: Nothing) -> str:
    """Clean and transform nuclear plant data."""
    input_path = os.path.join(DATA_INGESTION_DIR, "nuclear.csv")
    output_path = os.path.join(DATA_STAGING_DIR, "nuclear_clean_datas.csv")
    
    context.log.info(f"Cleaning nuclear data from {input_path}")
    
    try:
        with open(input_path, 'r', encoding='utf-8') as f:
            lines = f.readlines()
        
        # Basic cleaning: remove empty lines, normalize headers
        cleaned_lines = [line.strip() for line in lines if line.strip()]
        
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write('\n'.join(cleaned_lines))
        
        context.log.info(f"Saved cleaned nuclear data to {output_path}")
    except Exception as e:
        context.log.error(f"Failed to clean nuclear data: {e}")
        with open(output_path, 'w') as f:
            f.write("name,capacity,location\n")
    
    return output_path


@op
def import_thermal_clean_data(context: OpExecutionContext, nuclear_clean: str) -> str:
    """Clean and transform thermal plant data."""
    input_path = os.path.join(DATA_INGESTION_DIR, "thermal_plants_.csv")
    output_path = os.path.join(DATA_STAGING_DIR, "thermal_plants_clean.csv")
    
    context.log.info(f"Cleaning thermal data from {input_path}")
    
    try:
        with open(input_path, 'r', encoding='utf-8') as f:
            lines = f.readlines()
        
        cleaned_lines = [line.strip() for line in lines if line.strip()]
        
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write('\n'.join(cleaned_lines))
        
        context.log.info(f"Saved cleaned thermal data to {output_path}")
    except Exception as e:
        context.log.error(f"Failed to clean thermal data: {e}")
        with open(output_path, 'w') as f:
            f.write("name,capacity,location\n")
    
    return output_path


@op(
    required_resource_keys={"postgres"},
)
def create_power_plants_table(context: OpExecutionContext, thermal_clean: str) -> str:
    """Create the power plants table."""
    sql_file = os.path.join(SQL_DIR, "create_power_plant_table.sql")
    
    context.log.info("Creating power_plants table")
    
    # Default SQL if file doesn't exist
    default_sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        capacity FLOAT,
        location VARCHAR(255),
        plant_type VARCHAR(50)
    );
    """
    
    if os.path.exists(sql_file):
        with open(sql_file, 'r') as f:
            sql = f.read()
    else:
        sql = default_sql
        # Create the SQL file
        os.makedirs(os.path.dirname(sql_file), exist_ok=True)
        with open(sql_file, 'w') as f:
            f.write(sql)
    
    context.resources.postgres.execute_sql(sql)
    
    return "power_plants_table_created"


@op(
    required_resource_keys={"postgres"},
)
def create_death_table(context: OpExecutionContext, start: Nothing) -> str:
    """Create the deaths table."""
    sql_file = os.path.join(SQL_DIR, "create_death_table.sql")
    
    context.log.info("Creating deaths table")
    
    default_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        date_of_death DATE,
        location VARCHAR(255),
        city_code VARCHAR(10)
    );
    """
    
    if os.path.exists(sql_file):
        with open(sql_file, 'r') as f:
            sql = f.read()
    else:
        sql = default_sql
        os.makedirs(os.path.dirname(sql_file), exist_ok=True)
        with open(sql_file, 'w') as f:
            f.write(sql)
    
    context.resources.postgres.execute_sql(sql)
    
    return "deaths_table_created"


@op(
    required_resource_keys={"redis"},
)
def load_data_from_ingestion(context: OpExecutionContext, deaths_table: str) -> str:
    """Load death-data files and track imports in Redis."""
    context.log.info("Loading death data from ingestion")
    
    death_files = glob.glob(os.path.join(DATA_INGESTION_DIR, "death_*.txt"))
    
    all_death_data = []
    imported_files = []
    
    for filepath in death_files:
        try:
            with open(filepath, 'r', encoding='utf-8') as f:
                content = f.read()
            all_death_data.append(content)
            imported_files.append(os.path.basename(filepath))
            context.log.info(f"Loaded {filepath}")
        except Exception as e:
            context.log.warning(f"Failed to load {filepath}: {e}")
    
    # Store in Redis
    context.resources.redis.set("death_raw", json.dumps(all_death_data))
    context.resources.redis.set("imported_death_files", json.dumps(imported_files))
    
    context.log.info(f"Loaded {len(death_files)} death data files")
    
    return "death_data_loaded"


@op(
    required_resource_keys={"redis"},
)
def cleanse_death_data(context: OpExecutionContext, death_data_loaded: str) -> str:
    """Process raw death data and generate SQL insertion statements."""
    output_path = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    
    context.log.info("Cleansing death data")
    
    # Get raw data from Redis
    raw_data_json = context.resources.redis.get("death_raw")
    raw_data = json.loads(raw_data_json) if raw_data_json else []
    
    # Get city geo data for enrichment
    city_geo_path = os.path.join(DATA_INGESTION_DIR, "city_geo_loc.csv")
    city_lookup = {}
    
    if os.path.exists(city_geo_path):
        try:
            with open(city_geo_path, 'r', encoding='utf-8') as f:
                lines = f.readlines()[1:]  # Skip header
            for line in lines:
                parts = line.strip().split(',')
                if len(parts) >= 3:
                    city_lookup[parts[0]] = {'departement': parts[1], 'region': parts[2]}
        except Exception as e:
            context.log.warning(f"Failed to load city geo data: {e}")
    
    # Generate SQL insert statements
    sql_statements = []
    for data in raw_data:
        # Parse and transform death records
        lines = data.strip().split('\n')
        for line in lines:
            if line.strip():
                # Basic transformation - adjust based on actual data format
                sql_statements.append(f"INSERT INTO deaths (name, date_of_death, location) VALUES ('{line[:50]}', CURRENT_DATE, 'Unknown');")
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    context.log.info(f"Generated {len(sql_statements)} SQL statements at {output_path}")
    
    return output_path


@op
def death_emptiness_check(context: OpExecutionContext, death_sql_path: str) -> bool:
    """Decide whether death-data persistence should proceed."""
    context.log.info(f"Checking death data emptiness: {death_sql_path}")
    
    if not os.path.exists(death_sql_path):
        context.log.warning("Death SQL file does not exist")
        return False
    
    try:
        with open(death_sql_path, 'r') as f:
            content = f.read()
        
        # Check if there are actual insert statements
        insert_count = content.count("INSERT")
        
        if insert_count == 0:
            context.log.info("No death records to insert - skipping persistence")
            return False
        else:
            context.log.info(f"Found {insert_count} death records to insert")
            return True
    except Exception as e:
        context.log.error(f"Error checking death data: {e}")
        return False


@op(
    required_resource_keys={"postgres"},
)
def store_deaths_in_postgres(context: OpExecutionContext, should_persist: bool, death_sql_path: str) -> str:
    """Insert death data into PostgreSQL."""
    if not should_persist:
        context.log.info("Skipping death data persistence (emptiness check failed)")
        return "skipped"
    
    context.log.info(f"Storing deaths from {death_sql_path}")
    
    if os.path.exists(death_sql_path):
        with open(death_sql_path, 'r') as f:
            sql = f.read()
        context.resources.postgres.execute_sql(sql)
        context.log.info("Death data stored successfully")
    else:
        context.log.warning(f"SQL file not found: {death_sql_path}")
    
    return "deaths_stored"


@op(
    required_resource_keys={"redis"},
)
def clean_tmp_death_files(context: OpExecutionContext, deaths_stored: str) -> Nothing:
    """Clean temporary death-data artifacts."""
    context.log.info("Cleaning temporary death files")
    
    # Clean Redis keys
    context.resources.redis.delete("death_raw")
    context.resources.redis.delete("imported_death_files")
    
    # Clean SQL file
    death_sql_path = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    if os.path.exists(death_sql_path):
        os.remove(death_sql_path)
        context.log.info(f"Removed {death_sql_path}")
    
    context.log.info("Temporary death files cleaned")


@op
def create_plant_persist_sql_query(
    context: OpExecutionContext,
    power_plants_table: str,
) -> str:
    """Generate SQL insertion statements for plant data."""
    output_path = os.path.join(SQL_TMP_DIR, "plant_insert.sql")
    
    nuclear_path = os.path.join(DATA_STAGING_DIR, "nuclear_clean_datas.csv")
    thermal_path = os.path.join(DATA_STAGING_DIR, "thermal_plants_clean.csv")
    
    context.log.info("Generating plant SQL insert statements")
    
    sql_statements = []
    
    # Process nuclear plants
    if os.path.exists(nuclear_path):
        try:
            with open(nuclear_path, 'r', encoding='utf-8') as f:
                lines = f.readlines()[1:]  # Skip header
            for line in lines:
                parts = line.strip().split(',')
                if len(parts) >= 3:
                    name = parts[0].replace("'", "''")
                    capacity = parts[1] if parts[1] else '0'
                    location = parts[2].replace("'", "''") if len(parts) > 2 else 'Unknown'
                    sql_statements.append(
                        f"INSERT INTO power_plants (name, capacity, location, plant_type) "
                        f"VALUES ('{name}', {capacity}, '{location}', 'nuclear');"
                    )
        except Exception as e:
            context.log.warning(f"Failed to process nuclear data: {e}")
    
    # Process thermal plants
    if os.path.exists(thermal_path):
        try:
            with open(thermal_path, 'r', encoding='utf-8') as f:
                lines = f.readlines()[1:]  # Skip header
            for line in lines:
                parts = line.strip().split(',')
                if len(parts) >= 3:
                    name = parts[0].replace("'", "''")
                    capacity = parts[1] if parts[1] else '0'
                    location = parts[2].replace("'", "''") if len(parts) > 2 else 'Unknown'
                    sql_statements.append(
                        f"INSERT INTO power_plants (name, capacity, location, plant_type) "
                        f"VALUES ('{name}', {capacity}, '{location}', 'thermal');"
                    )
        except Exception as e:
            context.log.warning(f"Failed to process thermal data: {e}")
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    context.log.info(f"Generated {len(sql_statements)} plant SQL statements")
    
    return output_path


@op(
    required_resource_keys={"postgres"},
)
def store_plants_in_postgres(context: OpExecutionContext, plant_sql_path: str) -> Nothing:
    """Insert plant data into PostgreSQL."""
    context.log.info(f"Storing plants from {plant_sql_path}")
    
    if os.path.exists(plant_sql_path):
        with open(plant_sql_path, 'r') as f:
            sql = f.read()
        context.resources.postgres.execute_sql(sql)
        context.log.info("Plant data stored successfully")
    else:
        context.log.warning(f"SQL file not found: {plant_sql_path}")


@op
def staging_end(
    context: OpExecutionContext,
    clean_complete: Nothing,
    plants_stored: Nothing,
) -> Nothing:
    """End the staging stage."""
    context.log.info("Staging pipeline completed")


# =============================================================================
# Staging Pipeline Graph
# =============================================================================

@graph
def staging_pipeline():
    """Execute the staging-stage subgraph for transformation and persistence."""
    start = start_staging()
    
    # Nuclear/Thermal data processing chain
    nuclear_clean = import_nuclear_clean_data(start)
    thermal_clean = import_thermal_clean_data(nuclear_clean)
    power_plants_table = create_power_plants_table(thermal_clean)
    plant_sql = create_plant_persist_sql_query(power_plants_table)
    plants_stored = store_plants_in_postgres(plant_sql)
    
    # Death data processing chain
    deaths_table = create_death_table(start)
    death_data_loaded = load_data_from_ingestion(deaths_table)
    death_sql = cleanse_death_data(death_data_loaded)
    should_persist = death_emptiness_check(death_sql)
    
    # Conditional branch for death persistence
    deaths_stored = store_deaths_in_postgres(should_persist, death_sql)
    clean_complete = clean_tmp_death_files(deaths_stored)
    
    # End stage - both branches must complete
    staging_end(clean_complete, plants_stored)


# =============================================================================
# Top-Level Pipeline Ops
# =============================================================================

@op
def start_global(context: OpExecutionContext) -> Nothing:
    """Start the top-level pipeline."""
    context.log.info("=" * 60)
    context.log.info("Starting Government Data Integration Pipeline")
    context.log.info("=" * 60)
    ensure_directories()


@op
def end_global(context: OpExecutionContext, staging_complete: Nothing) -> Nothing:
    """Mark completion of the top-level pipeline."""
    context.log.info("=" * 60)
    context.log.info("Government Data Integration Pipeline Completed Successfully")
    context.log.info("=" * 60)


# =============================================================================
# Top-Level Job
# =============================================================================

@job(
    resource_defs={
        "postgres": postgres_resource,
        "redis": redis_resource,
    }
)
def global_dag():
    """Government Data Integration Pipeline - Process French government death-record and power-plant data."""
    start = start_global()
    ingestion_complete = ingestion_pipeline(start)
    staging_complete = staging_pipeline(ingestion_complete)
    end_global(staging_complete)


# =============================================================================
# Definitions
# =============================================================================

defs = Definitions(
    jobs=[global_dag],
    resources={
        "postgres": postgres_resource,
        "redis": redis_resource,
    }
)


if __name__ == '__main__':
    global_dag.execute_in_process()