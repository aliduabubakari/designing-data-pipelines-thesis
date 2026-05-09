from prefect import flow, task
from prefect.tasks import shell, sql, python
from prefect.blocks.system import Secret
import requests
import json
import csv
import os
import subprocess
import redis
import psycopg2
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
    cmd = f"curl -o {output_file} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download city geo data: {result.stderr}")
    return output_file

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_file = f"{INGESTION_DIR}/nuclear_plants.json"
    cmd = f"curl -o {output_file} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download nuclear metadata: {result.stderr}")
    return output_file

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_file: str):
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_file, 'r') as f:
        data = json.load(f)
    
    # Assuming the CSV URL is in the metadata
    csv_url = data['resources'][0]['url']  # Adjust based on actual structure
    output_file = f"{INGESTION_DIR}/nuclear.csv"
    cmd = f"curl -o {output_file} {csv_url}"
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
def get_death_resources(death_resource_file: str, max_resource: int = 5):
    """Download death-data files from the resource list."""
    with open(death_resource_file, 'r') as f:
        data = json.load(f)
    
    resources = data['resources'][:max_resource]
    downloaded_files = []
    for resource in resources:
        url = resource['url']
        filename = url.split('/')[-1]
        output_file = f"{INGESTION_DIR}/{filename}"
        cmd = f"curl -o {output_file} {url}"
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        if result.returncode != 0:
            raise Exception(f"Failed to download death data {url}: {result.stderr}")
        downloaded_files.append(output_file)
    return downloaded_files

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_file = f"{INGESTION_DIR}/thermal_plants.json"
    cmd = f"curl -o {output_file} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download thermal metadata: {result.stderr}")
    return output_file

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_file: str):
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_file, 'r') as f:
        data = json.load(f)
    
    # Assuming the CSV URL is in the metadata
    csv_url = data['resources'][0]['url']  # Adjust based on actual structure
    output_file = f"{INGESTION_DIR}/thermal_plants_.csv"
    cmd = f"curl -o {output_file} {csv_url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Failed to download thermal data: {result.stderr}")
    return output_file

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_file: str):
    """Clean and transform nuclear plant data."""
    # Placeholder for actual cleaning logic
    output_file = f"{STAGING_DIR}/nuclear_clean_datas.csv"
    with open(nuclear_csv_file, 'r') as infile, open(output_file, 'w') as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        for row in reader:
            # Add cleaning/transformation logic here
            writer.writerow(row)
    return output_file

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_file: str):
    """Clean and transform thermal plant data."""
    # Placeholder for actual cleaning logic
    output_file = f"{STAGING_DIR}/thermal_plants_clean.csv"
    with open(thermal_csv_file, 'r') as infile, open(output_file, 'w') as outfile:
        reader = csv.reader(infile)
        writer = csv.writer(outfile)
        for row in reader:
            # Add cleaning/transformation logic here
            writer.writerow(row)
    return output_file

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table."""
    sql_file = f"{SQL_DIR}/create_power_plant_table.sql"
    with open(sql_file, 'r') as f:
        query = f.read()
    
    # Get PostgreSQL connection details from Prefect Secret block
    conn_details = Secret.load("postgres-default").get()
    conn = psycopg2.connect(conn_details)
    cursor = conn.cursor()
    cursor.execute(query)
    conn.commit()
    cursor.close()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    sql_file = f"{SQL_DIR}/create_death_table.sql"
    with open(sql_file, 'r') as f:
        query = f.read()
    
    # Get PostgreSQL connection details from Prefect Secret block
    conn_details = Secret.load("postgres-default").get()
    conn = psycopg2.connect(conn_details)
    cursor = conn.cursor()
    cursor.execute(query)
    conn.commit()
    cursor.close()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[str]):
    """Load death-data files and track imports in Redis."""
    # Connect to Redis
    r = redis.Redis(host='redis', port=6379, db=0)
    
    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
            # Store raw death data in Redis
            r.set('death_raw', content)
            # Track imported files
            r.sadd('imported_death_files', file_path)
    
    return True

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_file: str):
    """Process raw death data and generate SQL insertion statements."""
    # Connect to Redis
    r = redis.Redis(host='redis', port=6379, db=0)
    raw_data = r.get('death_raw')
    
    # Placeholder for actual cleansing logic
    # This would involve processing the raw data and city geo data
    # to generate SQL insert statements
    
    sql_file = f"{TMP_SQL_DIR}/death_insert.sql"
    with open(sql_file, 'w') as f:
        f.write("-- Generated SQL insert statements for death data\n")
        # Add actual SQL generation logic here
    
    return sql_file

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_file: str):
    """Decide whether death-data persistence should proceed."""
    with open(sql_file, 'r') as f:
        content = f.read()
    
    # Check if SQL file has meaningful content
    if len(content.strip()) > 50:  # Arbitrary threshold
        return True
    return False

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_file: str):
    """Insert death data into PostgreSQL."""
    with open(sql_file, 'r') as f:
        query = f.read()
    
    # Get PostgreSQL connection details from Prefect Secret block
    conn_details = Secret.load("postgres-default").get()
    conn = psycopg2.connect(conn_details)
    cursor = conn.cursor()
    cursor.execute(query)
    conn.commit()
    cursor.close()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    # Connect to Redis
    r = redis.Redis(host='redis', port=6379, db=0)
    
    # Clean Redis keys
    r.delete('death_raw')
    r.delete('imported_death_files')
    
    # Clean SQL file
    sql_file = f"{TMP_SQL_DIR}/death_insert.sql"
    if os.path.exists(sql_file):
        os.remove(sql_file)

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_clean_file: str, thermal_clean_file: str):
    """Generate SQL insertion statements for plant data."""
    # Placeholder for actual SQL generation logic
    sql_file = f"{TMP_SQL_DIR}/plant_insert.sql"
    with open(sql_file, 'w') as f:
        f.write("-- Generated SQL insert statements for plant data\n")
        # Add actual SQL generation logic here
    
    return sql_file

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_file: str):
    """Insert plant data into PostgreSQL."""
    with open(sql_file, 'r') as f:
        query = f.read()
    
    # Get PostgreSQL connection details from Prefect Secret block
    conn_details = Secret.load("postgres-default").get()
    conn = psycopg2.connect(conn_details)
    cursor = conn.cursor()
    cursor.execute(query)
    conn.commit()
    cursor.close()
    conn.close()

@flow
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    # Parallel execution of data fetching tasks
    city_geo_task = get_city_code_geo.submit()
    nuclear_json_task = get_nuclear_json.submit()
    death_resource_task = get_death_resource_list.submit()
    thermal_json_task = get_thermal_json.submit()
    
    # Process the fetched data
    nuclear_data_task = get_nuclear_data.submit(nuclear_json_task.result())
    death_resources_task = get_death_resources.submit(death_resource_task.result())
    thermal_data_task = get_thermal_data.submit(thermal_json_task.result())
    
    # Wait for all tasks to complete
    return {
        "city_geo": city_geo_task.result(),
        "nuclear_data": nuclear_data_task.result(),
        "death_files": death_resources_task.result(),
        "thermal_data": thermal_data_task.result()
    }

@flow
def staging_pipeline(ingestion_results: Dict[str, Any]):
    """Execute the staging-stage subgraph for transformation and persistence."""
    # Clean and transform data
    nuclear_clean_task = import_nuclear_clean_data.submit(ingestion_results["nuclear_data"])
    thermal_clean_task = import_thermal_clean_data.submit(ingestion_results["thermal_data"])
    
    # Create tables
    create_power_plants_table.submit().result()
    create_death_table.submit().result()
    
    # Process death data
    load_data_task = load_data_from_ingestion.submit(ingestion_results["death_files"])
    cleanse_task = cleanse_death_data.submit(ingestion_results["city_geo"])
    emptiness_check = death_emptiness_check.submit(cleanse_task.result())
    
    # Conditional branch for death data persistence
    if emptiness_check.result():
        store_deaths_task = store_deaths_in_postgres.submit(cleanse_task.result())
        clean_tmp_task = clean_tmp_death_files.submit()
        clean_tmp_task.result()
    
    # Process plant data
    plant_sql_task = create_plant_persist_sql_query.submit(
        nuclear_clean_task.result(), thermal_clean_task.result()
    )
    store_plants_task = store_plants_in_postgres.submit(plant_sql_task.result())

@flow
def global_dag():
    """Main pipeline flow."""
    start_token = start_global()
    ingestion_results = ingestion_pipeline()
    staging_pipeline(ingestion_results)
    end_global()

if __name__ == "__main__":
    # Manual execution - for deployment scheduling, use Prefect deployment mechanisms
    global_dag()