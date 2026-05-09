import os
import json
import subprocess
import requests
import pandas as pd
from dagster import op, job, In, Out, Nothing, DynamicOut, DynamicOutput, graph
from dagster import get_dagster_logger

logger = get_dagster_logger()

# Minimal resource/config stubs
POSTGRES_CONN_STRING = "postgresql://user:pass@localhost:5432/postgres"
REDIS_CONN_STRING = "redis://localhost:6379"

@op(out=Out(Nothing))
def start_global():
    """Start the top-level pipeline."""
    logger.info("Starting global pipeline")

@op(out=Out(Nothing))
def end_global():
    """End the top-level pipeline."""
    logger.info("Global pipeline completed")

@op(out=Out(Nothing))
def ingestion_start():
    """Start the ingestion stage."""
    logger.info("Starting ingestion pipeline")

@op(out=Out(Nothing))
def ingestion_end():
    """End the ingestion stage."""
    logger.info("Ingestion pipeline completed")

@op(out=Out(Nothing))
def staging_start():
    """Start the staging stage."""
    logger.info("Starting staging pipeline")

@op(out=Out(Nothing))
def staging_end():
    """End the staging stage."""
    logger.info("Staging pipeline completed")

@op
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    cmd = f"curl -s -o {output_path} {url}"
    subprocess.run(cmd, shell=True, check=True)
    return output_path

@op
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    cmd = f"curl -s -o {output_path} {url}"
    subprocess.run(cmd, shell=True, check=True)
    return output_path

@op
def get_nuclear_data(nuclear_json_path):
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path) as f:
        data = json.load(f)
    
    # Extract CSV URL from metadata (simplified)
    csv_url = data.get("resources", [{}])[0].get("url", "")
    output_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    if csv_url:
        cmd = f"curl -s -o {output_path} {csv_url}"
        subprocess.run(cmd, shell=True, check=True)
    return output_path

@op
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()
    
    output_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(data, f)
    
    return output_path

@op(out=DynamicOut())
def get_death_resources(death_resources_path):
    """Download death-data files from the resource list."""
    with open(death_resources_path) as f:
        data = json.load(f)
    
    max_resource = 5
    resources = data.get("resources", [])[:max_resource]
    
    for i, resource in enumerate(resources):
        resource_url = resource.get("url")
        if resource_url:
            output_path = f"dags/data/ingestion/death_{i}.txt"
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            cmd = f"curl -s -o {output_path} {resource_url}"
            subprocess.run(cmd, shell=True, check=True)
            yield DynamicOutput(output_path, mapping_key=f"death_file_{i}")

@op
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    cmd = f"curl -s -o {output_path} {url}"
    subprocess.run(cmd, shell=True, check=True)
    return output_path

@op
def get_thermal_data(thermal_json_path):
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path) as f:
        data = json.load(f)
    
    # Extract CSV URL from metadata (simplified)
    csv_url = data.get("resources", [{}])[0].get("url", "")
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    if csv_url:
        cmd = f"curl -s -o {output_path} {csv_url}"
        subprocess.run(cmd, shell=True, check=True)
    return output_path

@op
def import_nuclear_clean_data(nuclear_csv_path):
    """Clean and transform nuclear plant data."""
    df = pd.read_csv(nuclear_csv_path)
    # Add cleaning logic here
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    return output_path

@op
def import_thermal_clean_data(thermal_csv_path):
    """Clean and transform thermal plant data."""
    df = pd.read_csv(thermal_csv_path)
    # Add cleaning logic here
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    return output_path

@op
def create_power_plants_table():
    """Create the power plants table."""
    # Simplified SQL execution
    sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name TEXT,
        type TEXT,
        capacity FLOAT,
        location TEXT
    )
    """
    # In practice, use proper PostgreSQL connection
    logger.info(f"Executing SQL: {sql}")
    return "power_plants"

@op
def create_death_table():
    """Create the deaths table."""
    # Simplified SQL execution
    sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        date DATE,
        location TEXT,
        count INTEGER
    )
    """
    # In practice, use proper PostgreSQL connection
    logger.info(f"Executing SQL: {sql}")
    return "deaths"

@op
def load_data_from_ingestion(death_files):
    """Load death-data files and track imports in Redis."""
    # Simplified Redis interaction
    logger.info(f"Loaded {len(death_files)} death files")
    # In practice, use proper Redis connection
    return {"death_raw": "redis_key_death_raw", "imported_death_files": "redis_key_imported"}

@op
def cleanse_death_data(redis_data, city_geo_path):
    """Process raw death data and generate SQL insertion statements."""
    # Simplified processing
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    sql_content = "INSERT INTO deaths (date, location, count) VALUES\n"
    # Add actual SQL generation logic here
    
    with open(output_path, 'w') as f:
        f.write(sql_content)
    
    return output_path

@op(out=Out(bool))
def death_emptiness_check(sql_path):
    """Decide whether death-data persistence should proceed."""
    with open(sql_path) as f:
        content = f.read()
    
    # Simple check for empty SQL
    is_empty = len(content.strip()) <= 50  # Adjust threshold as needed
    return not is_empty

@op
def store_deaths_in_postgres(sql_path, should_store):
    """Insert death data into PostgreSQL."""
    if not should_store:
        logger.info("Skipping death data storage - empty dataset")
        return None
    
    with open(sql_path) as f:
        sql = f.read()
    
    # In practice, use proper PostgreSQL connection
    logger.info(f"Executing death SQL: {sql}")
    return "deaths_table_updated"

@op
def clean_tmp_death_files(redis_data, sql_path, storage_result):
    """Clean temporary death-data artifacts."""
    if storage_result:
        logger.info("Cleaning temporary death files")
        # In practice, clean Redis keys and files
    else:
        logger.info("No death files to clean")
    return "cleaned"

@op
def create_plant_persist_sql_query(thermal_clean_path, nuclear_clean_path):
    """Generate SQL insertion statements for plant data."""
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Simplified SQL generation
    sql_content = "INSERT INTO power_plants (name, type, capacity, location) VALUES\n"
    # Add actual SQL generation logic here
    
    with open(output_path, 'w') as f:
        f.write(sql_content)
    
    return output_path

@op
def store_plants_in_postgres(sql_path):
    """Insert plant data into PostgreSQL."""
    with open(sql_path) as f:
        sql = f.read()
    
    # In practice, use proper PostgreSQL connection
    logger.info(f"Executing plant SQL: {sql}")
    return "plants_table_updated"

@graph
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    ingestion_start()
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_res_list = get_death_resource_list()
    thermal_json = get_thermal_json()
    
    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_res_list)
    thermal_data = get_thermal_data(thermal_json)
    
    ingestion_end()
    return {
        "city_geo": city_geo,
        "nuclear_data": nuclear_data,
        "death_files": death_resources,
        "thermal_data": thermal_data
    }

@graph
def staging_pipeline(ingestion_outputs):
    """Execute the staging-stage subgraph for transformation and persistence."""
    staging_start()
    
    nuclear_clean = import_nuclear_clean_data(ingestion_outputs["nuclear_data"])
    thermal_clean = import_thermal_clean_data(ingestion_outputs["thermal_data"])
    power_plants_table = create_power_plants_table()
    death_table = create_death_table()
    
    redis_data = load_data_from_ingestion(ingestion_outputs["death_files"])
    death_sql = cleanse_death_data(redis_data, ingestion_outputs["city_geo"])
    should_store = death_emptiness_check(death_sql)
    
    death_storage = store_deaths_in_postgres(death_sql, should_store)
    cleaning = clean_tmp_death_files(redis_data, death_sql, death_storage)
    
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    plant_storage = store_plants_in_postgres(plant_sql)
    
    staging_end()
    return {"death_storage": death_storage, "plant_storage": plant_storage}

@job
def global_dag():
    """Process French government death-record and power-plant data."""
    start = start_global()
    ingestion_outputs = ingestion_pipeline()
    staging_outputs = staging_pipeline(ingestion_outputs)
    end = end_global()
    
    # Define dependencies
    start >> ingestion_outputs
    ingestion_outputs >> staging_outputs
    staging_outputs >> end

if __name__ == "__main__":
    global_dag.execute_in_process()