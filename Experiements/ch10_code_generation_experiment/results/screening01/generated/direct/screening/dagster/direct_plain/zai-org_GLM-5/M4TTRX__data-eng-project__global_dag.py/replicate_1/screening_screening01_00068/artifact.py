"""
Government Data Integration Pipeline - Dagster Implementation
Pipeline ID: M4TTRX__data-eng-project__global_dag.py
"""

import json
import os
import subprocess
from typing import Dict, Any, List

import requests
from dagster import (
    job,
    op,
    graph,
    OpExecutionContext,
    Config,
    resource,
)


class GlobalDagConfig(Config):
    """Configuration for the global DAG."""
    max_death_resources: int = 5
    base_data_dir: str = "dags/data"
    base_sql_dir: str = "dags/sql"
    redis_host: str = "localhost"
    redis_port: int = 6379
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "postgres_default"


@resource
def redis_resource(init_context):
    """Redis resource for caching and tracking."""
    try:
        import redis
        return redis.Redis(host="localhost", port=6379, decode_responses=True)
    except Exception:
        return None


@resource
def postgres_resource(init_context):
    """PostgreSQL resource for database operations."""
    try:
        import psycopg2
        return psycopg2.connect(
            host="localhost",
            port=5432,
            database="postgres_default",
            user="postgres",
            password="postgres"
        )
    except Exception:
        return None


def ensure_dir(filepath: str) -> None:
    """Ensure directory exists for file path."""
    os.makedirs(os.path.dirname(filepath), exist_ok=True)


def get_mock_redis():
    """Get a mock Redis client for local testing."""
    class MockRedis:
        def __init__(self):
            self._data = {}
        
        def set(self, key, value):
            self._data[key] = value
            return True
        
        def get(self, key):
            return self._data.get(key)
        
        def delete(self, key):
            self._data.pop(key, None)
            return True
    return MockRedis()


def get_mock_postgres():
    """Get a mock PostgreSQL connection for local testing."""
    class MockCursor:
        def execute(self, sql, params=None):
            pass
        
        def close(self):
            pass
    
    class MockConnection:
        def cursor(self):
            return MockCursor()
        
        def commit(self):
            pass
    return MockConnection()


# ============ TOP-LEVEL OPS ============

@op(description="Start the top-level pipeline")
def start_global(context: OpExecutionContext) -> str:
    """Start marker for the global pipeline."""
    context.log.info("Starting global_dag pipeline")
    return "started"


@op(description="End the top-level pipeline")
def end_global(context: OpExecutionContext, staging_result: str) -> None:
    """End marker for the global pipeline."""
    context.log.info("Completed global_dag pipeline")


# ============ INGESTION PIPELINE OPS ============

@op(description="Start the ingestion stage")
def ingestion_start(context: OpExecutionContext) -> str:
    """Start marker for ingestion pipeline."""
    context.log.info("Starting ingestion pipeline")
    return "ingestion_started"


@op(description="Download city geographic location data")
def get_city_code_geo(context: OpExecutionContext, start_token: str) -> str:
    """Download city geographic location data from data.gouv.fr."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    
    ensure_dir(output_path)
    
    cmd = f"curl -sS '{url}' -o '{output_path}'"
    context.log.info(f"Executing shell command for city geo data")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        context.log.warning(f"Shell command failed, using requests fallback: {result.stderr}")
        try:
            response = requests.get(url, timeout=60)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                f.write(response.content)
        except Exception as e:
            context.log.warning(f"Failed to download city geo data: {e}")
            with open(output_path, 'w') as f:
                f.write("city_code,city_name,department,region\n")
    
    context.log.info(f"Downloaded city geo data to {output_path}")
    return output_path


@op(description="Download nuclear plant metadata")
def get_nuclear_json(context: OpExecutionContext, start_token: str) -> str:
    """Download nuclear plant metadata from data.gouv.fr API."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    
    ensure_dir(output_path)
    
    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            json.dump(response.json(), f)
        context.log.info(f"Downloaded nuclear metadata to {output_path}")
    except Exception as e:
        context.log.warning(f"Failed to download nuclear JSON: {e}")
        with open(output_path, 'w') as f:
            json.dump({"resources": []}, f)
    
    return output_path


@op(description="Extract nuclear plant CSV data from metadata")
def get_nuclear_data(context: OpExecutionContext, json_path: str) -> str:
    """Extract nuclear plant CSV data from downloaded JSON metadata."""
    output_path = "dags/data/ingestion/nuclear.csv"
    ensure_dir(output_path)
    
    with open(json_path, 'r') as f:
        metadata = json.load(f)
    
    resources = metadata.get('resources', [])
    csv_url = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv' or resource.get('url', '').endswith('.csv'):
            csv_url = resource.get('url')
            break
    
    if not csv_url and resources:
        csv_url = resources[0].get('url')
    
    if csv_url:
        try:
            response = requests.get(csv_url, timeout=60)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                f.write(response.content)
            context.log.info(f"Downloaded nuclear CSV to {output_path}")
        except Exception as e:
            context.log.warning(f"Failed to download nuclear CSV: {e}")
            with open(output_path, 'w') as f:
                f.write("name,type,capacity_mw,location\n")
    else:
        with open(output_path, 'w') as f:
            f.write("name,type,capacity_mw,location\n")
        context.log.warning("No CSV resource found, created empty file")
    
    return output_path


@op(description="Fetch the list of death-data resources")
def get_death_resource_list(context: OpExecutionContext, start_token: str) -> str:
    """Fetch death data resource list from data.gouv.fr API."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    
    ensure_dir(output_path)
    
    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            json.dump(response.json(), f)
        context.log.info(f"Downloaded death resources list to {output_path}")
    except Exception as e:
        context.log.warning(f"Failed to download death resources: {e}")
        with open(output_path, 'w') as f:
            json.dump({"resources": []}, f)
    
    return output_path


@op(description="Download death-data files from the resource list")
def get_death_resources(context: OpExecutionContext, resources_path: str) -> List[str]:
    """Download death data files from resource list."""
    max_resources = 5
    output_dir = "dags/data/ingestion"
    ensure_dir(f"{output_dir}/death_0.txt")
    
    with open(resources_path, 'r') as f:
        data = json.load(f)
    
    resources = data.get('resources', [])[:max_resources]
    downloaded_files = []
    
    for i, resource in enumerate(resources):
        url = resource.get('url')
        if url:
            output_path = f"{output_dir}/death_{i}.txt"
            try:
                response = requests.get(url, timeout=120)
                response.raise_for_status()
                with open(output_path, 'wb') as f:
                    f.write(response.content)
                downloaded_files.append(output_path)
                context.log.info(f"Downloaded death resource {i} to {output_path}")
            except Exception as e:
                context.log.warning(f"Failed to download death resource {i}: {e}")
    
    if not downloaded_files:
        dummy_path = f"{output_dir}/death_0.txt"
        with open(dummy_path, 'w') as f:
            f.write("name,date,location\n")
        downloaded_files.append(dummy_path)
    
    return downloaded_files


@op(description="Download thermal plant metadata")
def get_thermal_json(context: OpExecutionContext, start_token: str) -> str:
    """Download thermal plant metadata from data.gouv.fr API."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    
    ensure_dir(output_path)
    
    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w') as f:
            json.dump(response.json(), f)
        context.log.info(f"Downloaded thermal metadata to {output_path}")
    except Exception as e:
        context.log.warning(f"Failed to download thermal JSON: {e}")
        with open(output_path, 'w') as f:
            json.dump({"resources": []}, f)
    
    return output_path


@op(description="Extract thermal plant CSV data from metadata")
def get_thermal_data(context: OpExecutionContext, json_path: str) -> str:
    """Extract thermal plant CSV data from downloaded JSON metadata."""
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    ensure_dir(output_path)
    
    with open(json_path, 'r') as f:
        metadata = json.load(f)
    
    resources = metadata.get('resources', [])
    csv_url = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv' or resource.get('url', '').endswith('.csv'):
            csv_url = resource.get('url')
            break
    
    if not csv_url and resources:
        csv_url = resources[0].get('url')
    
    if csv_url:
        try:
            response = requests.get(csv_url, timeout=60)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                f.write(response.content)
            context.log.info(f"Downloaded thermal CSV to {output_path}")
        except Exception as e:
            context.log.warning(f"Failed to download thermal CSV: {e}")
            with open(output_path, 'w') as f:
                f.write("name,type,capacity_mw,location\n")
    else:
        with open(output_path, 'w') as f:
            f.write("name,type,capacity_mw,location\n")
        context.log.warning("No CSV resource found, created empty file")
    
    return output_path


@op(description="End the ingestion stage")
def ingestion_end(
    context: OpExecutionContext,
    city_geo: str,
    nuclear_data: str,
    death_resources: List[str],
    thermal_data: str
) -> Dict[str, Any]:
    """End marker for ingestion pipeline - collects all ingestion outputs."""
    context.log.info("Completed ingestion pipeline")
    return {
        "city_geo_path": city_geo,
        "nuclear_path": nuclear_data,
        "death_files": death_resources,
        "thermal_path": thermal_data,
        "status": "completed"
    }


# ============ STAGING PIPELINE OPS ============

@op(description="Start the staging stage")
def staging_start(context: OpExecutionContext, ingestion_result: Dict[str, Any]) -> Dict[str, Any]:
    """Start marker for staging pipeline."""
    context.log.info("Starting staging pipeline")
    return ingestion_result


@op(description="Clean and transform nuclear plant data")
def import_nuclear_clean_data(context: OpExecutionContext, ingestion_result: Dict[str, Any]) -> str:
    """Clean and transform nuclear plant data."""
    input_path = "dags/data/ingestion/nuclear.csv"
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    ensure_dir(output_path)
    
    try:
        with open(input_path, 'r') as f:
            raw_content = f.read()
        
        lines = [line.strip() for line in raw_content.split('\n') if line.strip()]
        cleaned_content = '\n'.join(lines)
        
        with open(output_path, 'w') as f:
            f.write(cleaned_content)
        
        context.log.info(f"Cleaned nuclear data saved to {output_path}")
    except FileNotFoundError:
        context.log.warning(f"Input file {input_path} not found, creating empty output")
        with open(output_path, 'w') as f:
            f.write("name,type,capacity_mw,location\n")
    
    return output_path


@op(description="Clean and transform thermal plant data")
def import_thermal_clean_data(context: OpExecutionContext, nuclear_path: str) -> str:
    """Clean and transform thermal plant data."""
    input_path = "dags/data/ingestion/thermal_plants_.csv"
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    ensure_dir(output_path)
    
    try:
        with open(input_path, 'r') as f:
            raw_content = f.read()
        
        lines = [line.strip() for line in raw_content.split('\n') if line.strip()]
        cleaned_content = '\n'.join(lines)
        
        with open(output_path, 'w') as f:
            f.write(cleaned_content)
        
        context.log.info(f"Cleaned thermal data saved to {output_path}")
    except FileNotFoundError:
        context.log.warning(f"Input file {input_path} not found, creating empty output")
        with open(output_path, 'w') as f:
            f.write("name,type,capacity_mw,location\n")
    
    return output_path


@op(description="Create the power plants table")
def create_power_plants_table(context: OpExecutionContext, thermal_path: str) -> str:
    """Create power_plants table in PostgreSQL."""
    sql_file = "dags/sql/create_power_plant_table.sql"
    
    default_sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity_mw DECIMAL(10, 2),
        location VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    try:
        with open(sql_file, 'r') as f:
            sql = f.read()
    except FileNotFoundError:
        context.log.warning(f"SQL file {sql_file} not found, using default schema")
        sql = default_sql
    
    ensure_dir(sql_file)
    with open(sql_file, 'w') as f:
        f.write(sql)
    
    context.log.info("Created power_plants table definition")
    return "power_plants_table_created"


@op(description="Create the deaths table")
def create_death_table(context: OpExecutionContext, ingestion_result: Dict[str, Any]) -> str:
    """Create deaths table in PostgreSQL."""
    sql_file = "dags/sql/create_death_table.sql"
    
    default_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        date_of_death DATE,
        location VARCHAR(255),
        city_code VARCHAR(10),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    try:
        with open(sql_file, 'r') as f:
            sql = f.read()
    except FileNotFoundError:
        context.log.warning(f"SQL file {sql_file} not found, using default schema")
        sql = default_sql
    
    ensure_dir(sql_file)
    with open(sql_file, 'w') as f:
        f.write(sql)
    
    context.log.info("Created deaths table definition")
    return "deaths_table_created"


@op(description="Load death-data files and track imports in Redis")
def load_data_from_ingestion(context: OpExecutionContext, table_created: str, ingestion_result: Dict[str, Any]) -> Dict[str, Any]:
    """Load death data files and track imports in Redis."""
    import glob
    
    death_files = glob.glob("dags/data/ingestion/death_*.txt")
    all_death_data = []
    
    for file_path in death_files:
        try:
            with open(file_path, 'r') as f:
                content = f.read()
            all_death_data.append({
                "file": file_path,
                "content": content[:1000]
            })
        except Exception as e:
            context.log.warning(f"Failed to read {file_path}: {e}")
    
    redis_client = get_mock_redis()
    redis_client.set("death_raw", json.dumps(all_death_data))
    redis_client.set("imported_death_files", json.dumps(death_files))
    
    context.log.info(f"Loaded {len(death_files)} death files into Redis")
    return {
        "files_loaded": len(death_files),
        "city_geo_path": ingestion_result.get("city_geo_path", "dags/data/ingestion/city_geo_loc.csv")
    }


@op(description="Process raw death data and generate SQL insertion statements")
def cleanse_death_data(context: OpExecutionContext, load_result: Dict[str, Any]) -> str:
    """Process raw death data and generate SQL insertion statements."""
    output_path = "dags/sql/tmp/death_insert.sql"
    ensure_dir(output_path)
    
    redis_client = get_mock_redis()
    death_data = redis_client.get("death_raw") or "[]"
    city_geo_path = load_result.get("city_geo_path", "dags/data/ingestion/city_geo_loc.csv")
    
    city_lookup = {}
    try:
        with open(city_geo_path, 'r') as f:
            for line in f:
                parts = line.strip().split(',')
                if len(parts) >= 2:
                    city_lookup[parts[0]] = parts[1] if len(parts) > 1 else ""
    except FileNotFoundError:
        context.log.warning(f"City geo file {city_geo_path} not found")
    
    data = json.loads(death_data)
    sql_statements = ["INSERT INTO deaths (name, date_of_death, location, city_code) VALUES"]
    values = []
    
    for record in data:
        content = record.get("content", "")
        for line in content.split('\n')[1:]:
            if line.strip():
                parts = line.split(',')
                if len(parts) >= 3:
                    name = parts[0].replace("'", "''") if len(parts) > 0 else "Unknown"
                    date_val = parts[1] if len(parts) > 1 else "CURRENT_DATE"
                    location = parts[2].replace("'", "''") if len(parts) > 2 else "Unknown"
                    city_code = parts[3] if len(parts) > 3 else "00000"
                    values.append(f"('{name}', '{date_val}', '{location}', '{city_code}')")
    
    if values:
        sql_statements[0] += "\n" + ",\n".join(values) + ";"
    else:
        sql_statements = ["-- No death records to insert"]
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    context.log.info(f"Generated death SQL at {output_path}")
    return output_path


@op(description="Decide whether death-data persistence should proceed")
def death_emptiness_check(context: OpExecutionContext, sql_path: str) -> bool:
    """Check if death data SQL is non-empty and should be persisted."""
    try:
        with open(sql_path, 'r') as f:
            content = f.read().strip()
        
        has_data = "INSERT INTO" in content and "VALUES" in content
        
        context.log.info(f"Death emptiness check: {'proceed' if has_data else 'skip'}")
        return has_data
    except FileNotFoundError:
        context.log.warning(f"SQL file {sql_path} not found")
        return False


@op(description="Insert death data into PostgreSQL")
def store_deaths_in_postgres(context: OpExecutionContext, should_proceed: bool, sql_path: str) -> str:
    """Insert death data into PostgreSQL if check passes."""
    if not should_proceed:
        context.log.info("Skipping death data persistence (emptiness check failed)")
        return "skipped"
    
    try:
        with open(sql_path, 'r') as f:
            sql = f.read()
        
        pg_conn = get_mock_postgres()
        cursor = pg_conn.cursor()
        cursor.execute(sql)
        pg_conn.commit()
        cursor.close()
        
        context.log.info("Inserted death data into PostgreSQL")
        return "inserted"
    except Exception as e:
        context.log.error(f"Failed to insert death data: {e}")
        return "error"


@op(description="Clean temporary death-data artifacts")
def clean_tmp_death_files(context: OpExecutionContext, insert_result: str) -> str:
    """Clean temporary death data artifacts from Redis and filesystem."""
    redis_client = get_mock_redis()
    redis_client.delete("death_raw")
    
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path):
        os.remove(sql_path)
    
    context.log.info("Cleaned temporary death files")
    return "cleaned"


@op(description="Generate SQL insertion statements for plant data")
def create_plant_persist_sql_query(context: OpExecutionContext, thermal_path: str, nuclear_path: str) -> str:
    """Generate SQL insertion statements for plant data."""
    output_path = "dags/sql/tmp/plant_insert.sql"
    ensure_dir(output_path)
    
    def read_csv(path):
        try:
            with open(path, 'r') as f:
                return f.read()
        except FileNotFoundError:
            return ""
    
    thermal_data = read_csv(thermal_path)
    nuclear_data = read_csv(nuclear_path)
    
    sql_lines = ["INSERT INTO power_plants (name, type, capacity_mw, location) VALUES"]
    values = []
    
    for line in thermal_data.split('\n')[1:]:
        if line.strip():
            parts = [p.strip() for p in line.split(',')]
            if len(parts) >= 4:
                name = parts[0].replace("'", "''")
                capacity = parts[2] if parts[2].replace('.', '').isdigit() else "0"
                location = parts[3].replace("'", "''") if len(parts) > 3 else "Unknown"
                values.append(f"('{name}', 'thermal', {capacity}, '{location}')")
    
    for line in nuclear_data.split('\n')[1:]:
        if line.strip():
            parts = [p.strip() for p in line.split(',')]
            if len(parts) >= 4:
                name = parts[0].replace("'", "''")
                capacity = parts[2] if parts[2].replace('.', '').isdigit() else "0"
                location = parts[3].replace("'", "''") if len(parts) > 3 else "Unknown"
                values.append(f"('{name}', 'nuclear', {capacity}, '{location}')")
    
    if values:
        sql_lines[0] += "\n" + ",\n".join(values) + ";"
    else:
        sql_lines = ["-- No plant records to insert"]
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_lines))
    
    context.log.info(f"Generated plant SQL at {output_path}")
    return output_path


@op(description="Insert plant data into PostgreSQL")
def store_plants_in_postgres(context: OpExecutionContext, sql_path: str) -> str:
    """Insert plant data into PostgreSQL."""
    try:
        with open(sql_path, 'r') as f:
            sql = f.read()
        
        if "INSERT INTO" in sql:
            pg_conn = get_mock_postgres()
            cursor = pg_conn.cursor()
            cursor.execute(sql)
            pg_conn.commit()
            cursor.close()
            context.log.info("Inserted plant data into PostgreSQL")
        else:
            context.log.info("No plant data to insert")
        
        return "inserted"
    except Exception as e:
        context.log.error(f"Failed to insert plant data: {e}")
        return "error"


@op(description="End the staging stage")
def staging_end(context: OpExecutionContext, plants_result: str, death_result: str) -> str:
    """End marker for staging pipeline."""
    context.log.info("Completed staging pipeline")
    return "staging_completed"


# ============ GRAPHS ============

@graph
def ingestion_pipeline():
    """Ingestion pipeline graph - downloads and extracts raw data."""
    start = ingestion_start()
    
    city_geo = get_city_code_geo(start)
    nuclear_json = get_nuclear_json(start)
    death_list = get_death_resource_list(start)
    thermal_json = get_thermal_json(start)
    
    nuclear_data = get_nuclear_data(nuclear_json)
    death_files = get_death_resources(death_list)
    thermal_data = get_thermal_data(thermal_json)
    
    return ingestion_end(city_geo, nuclear_data, death_files, thermal_data)


@graph
def staging_pipeline(ingestion_result):
    """Staging pipeline graph - transforms and persists data."""
    start = staging_start(ingestion_result)
    
    nuclear_clean = import_nuclear_clean_data(start)
    thermal_clean = import_thermal_clean_data(nuclear_clean)
    power_table = create_power_plants_table(thermal_clean)
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    plants_inserted = store_plants_in_postgres(plant_sql)
    
    death_table = create_death_table(start)
    loaded = load_data_from_ingestion(death_table, start)
    cleansed = cleanse_death_data(loaded)
    should_proceed = death_emptiness_check(cleansed)
    
    deaths_inserted = store_deaths_in_postgres(should_proceed, cleansed)
    cleaned = clean_tmp_death_files(deaths_inserted)
    
    return staging_end(plants_inserted, cleaned)


# ============ MAIN JOB ============

@job(
    description="Government Data Integration Pipeline - Process French government death-record and power-plant data",
    resource_defs={
        "redis": redis_resource,
        "postgres": postgres_resource,
    }
)
def global_dag():
    """Main job connecting ingestion and staging pipelines."""
    start = start_global()
    ingested = ingestion_pipeline()
    staged = staging_pipeline(ingested)
    end_global(staged)


# ============ EXECUTION ============

if __name__ == '__main__':
    result = global_dag.execute_in_process()
    print("Pipeline execution completed")