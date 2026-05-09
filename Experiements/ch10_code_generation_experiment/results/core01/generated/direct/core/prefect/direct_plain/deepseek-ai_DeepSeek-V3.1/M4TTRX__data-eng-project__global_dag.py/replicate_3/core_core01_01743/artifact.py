from prefect import flow, task
from prefect.tasks import shell, sql
from prefect.blocks.system import Secret
import requests
import json
import os
import csv
import redis
import subprocess
from typing import List, Dict, Any
from pathlib import Path

# Constants
DATA_DIR = "dags/data"
INGESTION_DIR = f"{DATA_DIR}/ingestion"
STAGING_DIR = f"{DATA_DIR}/staging"
SQL_DIR = "dags/sql"
TMP_SQL_DIR = f"{SQL_DIR}/tmp"

# Create directories if they don't exist
Path(INGESTION_DIR).mkdir(parents=True, exist_ok=True)
Path(STAGING_DIR).mkdir(parents=True, exist_ok=True)
Path(TMP_SQL_DIR).mkdir(parents=True, exist_ok=True)

@task(retries=1, retry_delay_seconds=10)
def start_global():
    """Start the top-level pipeline."""
    return "start_token"

@task(retries=1, retry_delay_seconds=10)
def end_global():
    """Mark completion of the top-level pipeline."""
    pass

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_file = f"{INGESTION_DIR}/city_geo_loc.csv"
    cmd = f"curl -L -o {output_file} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download city geo data: {result.stderr}")
    return output_file

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_file = f"{INGESTION_DIR}/nuclear_plants.json"
    cmd = f"curl -L -o {output_file} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download nuclear metadata: {result.stderr}")
    return output_file

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_file: str):
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_file, 'r') as f:
        data = json.load(f)
    
    # Extract CSV URL from metadata (simplified)
    csv_url = data.get('resources', [{}])[0].get('url', '')
    if not csv_url:
        raise Exception("No CSV URL found in nuclear metadata")
    
    output_file = f"{INGESTION_DIR}/nuclear.csv"
    cmd = f"curl -L -o {output_file} {csv_url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download nuclear data: {result.stderr}")
    return output_file

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    response = requests.get(url)
    if response.status_code != 200:
        raise Exception(f"Failed to fetch death resource list: {response.status_code}")
    
    data = response.json()
    output_file = f"{INGESTION_DIR}/death_resources.json"
    with open(output_file, 'w') as f:
        json.dump(data, f)
    return output_file

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resources_file: str, max_resource: int = 5):
    """Download death-data files from the resource list."""
    with open(death_resources_file, 'r') as f:
        data = json.load(f)
    
    resources = data.get('resources', [])[:max_resource]
    downloaded_files = []
    
    for i, resource in enumerate(resources):
        url = resource.get('url')
        if url:
            output_file = f"{INGESTION_DIR}/death_{i}.txt"
            cmd = f"curl -L -o {output_file} {url}"
            result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
            if result.returncode != 0:
                raise Exception(f"Failed to download death data {i}: {result.stderr}")
            downloaded_files.append(output_file)
    
    return downloaded_files

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_file = f"{INGESTION_DIR}/thermal_plants.json"
    cmd = f"curl -L -o {output_file} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download thermal metadata: {result.stderr}")
    return output_file

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_file: str):
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_file, 'r') as f:
        data = json.load(f)
    
    # Extract CSV URL from metadata (simplified)
    csv_url = data.get('resources', [{}])[0].get('url', '')
    if not csv_url:
        raise Exception("No CSV URL found in thermal metadata")
    
    output_file = f"{INGESTION_DIR}/thermal_plants_.csv"
    cmd = f"curl -L -o {output_file} {csv_url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download thermal data: {result.stderr}")
    return output_file

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_file: str):
    """Clean and transform nuclear plant data."""
    output_file = f"{STAGING_DIR}/nuclear_clean_datas.csv"
    # Simplified cleaning process - copy file as-is
    with open(nuclear_csv_file, 'r') as infile, open(output_file, 'w') as outfile:
        outfile.write(infile.read())
    return output_file

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_file: str):
    """Clean and transform thermal plant data."""
    output_file = f"{STAGING_DIR}/thermal_plants_clean.csv"
    # Simplified cleaning process - copy file as-is
    with open(thermal_csv_file, 'r') as infile, open(output_file, 'w') as outfile:
        outfile.write(infile.read())
    return output_file

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table."""
    # Assuming SQL file exists at dags/sql/create_power_plant_table.sql
    sql_file = f"{SQL_DIR}/create_power_plant_table.sql"
    with open(sql_file, 'r') as f:
        sql_query = f.read()
    
    # Execute SQL (simplified - would use proper database connection)
    # postgres_block = Secret.load("postgres-default")
    # connection_string = postgres_block.get()
    # Execute sql_query against database
    print(f"Executing SQL: {sql_query[:100]}...")
    return "power_plants_table_created"

@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    # Assuming SQL file exists at dags/sql/create_death_table.sql
    sql_file = f"{SQL_DIR}/create_death_table.sql"
    with open(sql_file, 'r') as f:
        sql_query = f.read()
    
    # Execute SQL (simplified - would use proper database connection)
    print(f"Executing SQL: {sql_query[:100]}...")
    return "death_table_created"

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[str]):
    """Load death-data files and track imports in Redis."""
    # Connect to Redis (simplified)
    # redis_client = redis.Redis(host='redis', port=6379)
    
    for death_file in death_files:
        with open(death_file, 'r') as f:
            data = f.read()
            # redis_client.set('death_raw', data)
            # redis_client.sadd('imported_death_files', death_file)
    
    return death_files

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(death_files: List[str], city_geo_file: str):
    """Process raw death data and generate SQL insertion statements."""
    # Read city geo data
    city_data = {}
    with open(city_geo_file, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            city_data[row['code_commune']] = row
    
    # Process death files and generate SQL
    sql_statements = []
    for death_file in death_files:
        with open(death_file, 'r') as f:
            # Simplified processing
            for line in f:
                # Process line and generate SQL insert
                sql_statements.append(f"INSERT INTO deaths VALUES (...);")
    
    output_file = f"{TMP_SQL_DIR}/death_insert.sql"
    with open(output_file, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return output_file

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(death_sql_file: str):
    """Decide whether death-data persistence should proceed."""
    with open(death_sql_file, 'r') as f:
        content = f.read()
    
    if content.strip():
        return "proceed"
    else:
        return "skip"

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(death_sql_file: str):
    """Insert death data into PostgreSQL."""
    with open(death_sql_file, 'r') as f:
        sql_query = f.read()
    
    # Execute SQL (simplified)
    print(f"Executing death SQL: {sql_query[:100]}...")
    return "deaths_stored"

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(death_files: List[str], death_sql_file: str):
    """Clean temporary death-data artifacts."""
    for death_file in death_files:
        if os.path.exists(death_file):
            os.remove(death_file)
    
    if os.path.exists(death_sql_file):
        os.remove(death_sql_file)
    
    # Clear Redis data (simplified)
    # redis_client = redis.Redis(host='redis', port=6379)
    # redis_client.delete('death_raw')
    # redis_client.delete('imported_death_files')
    
    return "cleaned"

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(thermal_clean_file: str, nuclear_clean_file: str):
    """Generate SQL insertion statements for plant data."""
    sql_statements = []
    
    # Process thermal data
    with open(thermal_clean_file, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            sql_statements.append(f"INSERT INTO power_plants VALUES (...);")
    
    # Process nuclear data
    with open(nuclear_clean_file, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            sql_statements.append(f"INSERT INTO power_plants VALUES (...);")
    
    output_file = f"{TMP_SQL_DIR}/plant_insert.sql"
    with open(output_file, 'w') as f:
        f.write('\n'.join(sql_statements))
    
    return output_file

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(plant_sql_file: str):
    """Insert plant data into PostgreSQL."""
    with open(plant_sql_file, 'r') as f:
        sql_query = f.read()
    
    # Execute SQL (simplified)
    print(f"Executing plant SQL: {sql_query[:100]}...")
    return "plants_stored"

@flow
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    city_geo = get_city_code_geo.submit()
    nuclear_json = get_nuclear_json.submit()
    death_resource_list = get_death_resource_list.submit()
    thermal_json = get_thermal_json.submit()
    
    nuclear_data = get_nuclear_data.submit(nuclear_json.result())
    death_resources = get_death_resources.submit(death_resource_list.result())
    thermal_data = get_thermal_data.submit(thermal_json.result())
    
    # Wait for all tasks to complete
    return {
        "city_geo": city_geo.result(),
        "nuclear_data": nuclear_data.result(),
        "death_files": death_resources.result(),
        "thermal_data": thermal_data.result()
    }

@flow
def staging_pipeline(ingestion_results: Dict[str, Any]):
    """Execute the staging-stage subgraph for transformation and persistence."""
    nuclear_clean = import_nuclear_clean_data.submit(ingestion_results["nuclear_data"])
    thermal_clean = import_thermal_clean_data.submit(ingestion_results["thermal_data"])
    create_plants_table = create_power_plants_table.submit()
    create_deaths_table = create_death_table.submit()
    
    # Wait for cleaning and table creation
    nuclear_clean.result()
    thermal_clean.result()
    create_plants_table.result()
    create_deaths_table.result()
    
    # Process death data
    death_files_loaded = load_data_from_ingestion.submit(ingestion_results["death_files"])
    death_sql = cleanse_death_data.submit(death_files_loaded.result(), ingestion_results["city_geo"])
    emptiness_check = death_emptiness_check.submit(death_sql.result())
    
    # Conditional branch for death data
    if emptiness_check.result() == "proceed":
        deaths_stored = store_deaths_in_postgres.submit(death_sql.result())
        clean_tmp = clean_tmp_death_files.submit(ingestion_results["death_files"], death_sql.result())
        clean_tmp.result()
        deaths_stored.result()
    
    # Process plant data
    plant_sql = create_plant_persist_sql_query.submit(thermal_clean.result(), nuclear_clean.result())
    plants_stored = store_plants_in_postgres.submit(plant_sql.result())
    plants_stored.result()

@flow
def global_dag():
    """Main pipeline flow."""
    start_token = start_global()
    ingestion_results = ingestion_pipeline()
    staging_pipeline(ingestion_results)
    end_global()

if __name__ == "__main__":
    # Manual schedule - deployment scheduling would be configured separately
    global_dag()