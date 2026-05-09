from prefect import flow, task
from prefect.tasks import shell, task_inputs
import requests
import json
import subprocess
import os
import pandas as pd
import redis
import psycopg2
from typing import List, Dict, Any
from pathlib import Path

# Redis and PostgreSQL connection details (to be configured appropriately)
REDIS_HOST = 'redis'
REDIS_PORT = 6379
POSTGRES_CONN_STRING = 'postgres_default'

@task(retries=1, retry_delay_seconds=10)
def start_global():
    """Start the top-level pipeline."""
    pass

@task(retries=1, retry_delay_seconds=10)
def end_global():
    """Mark completion of the top-level pipeline."""
    pass

@flow
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    # Start the ingestion stage
    ingestion_start()
    
    # Run parallel tasks for data ingestion
    city_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_resource_list_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()
    
    # Process the fetched data
    nuclear_data_future = get_nuclear_data.submit(wait_for=[nuclear_json_future])
    death_resources_future = get_death_resources.submit(wait_for=[death_resource_list_future])
    thermal_data_future = get_thermal_data.submit(wait_for=[thermal_json_future])
    
    # Wait for all tasks to complete
    city_future.result()
    nuclear_data_future.result()
    death_resources_future.result()
    thermal_data_future.result()
    
    # End the ingestion stage
    ingestion_end()

@task(retries=1, retry_delay_seconds=10)
def ingestion_start():
    """Start the ingestion stage."""
    pass

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(f"curl -o {output_path} {url}", shell=True, check=True)

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(f"curl -o {output_path} {url}", shell=True, check=True)

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data():
    """Extract nuclear plant CSV data from metadata."""
    input_path = "dags/data/ingestion/nuclear_plants.json"
    output_path = "dags/data/ingestion/nuclear.csv"
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    # Extract CSV URL from metadata (simplified)
    csv_url = data['resources'][0]['url']  # Assuming first resource is CSV
    subprocess.run(f"curl -o {output_path} {csv_url}", shell=True, check=True)

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)

@task(retries=1, retry_delay_seconds=10)
def get_death_resources():
    """Download death-data files from the resource list."""
    input_path = "dags/data/ingestion/death_resources.json"
    max_resources = 5
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    resources = data['resources'][:max_resources]
    for i, resource in enumerate(resources):
        url = resource['url']
        output_path = f"dags/data/ingestion/death_{i}.txt"
        subprocess.run(f"curl -o {output_path} {url}", shell=True, check=True)

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(f"curl -o {output_path} {url}", shell=True, check=True)

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data():
    """Extract thermal plant CSV data from metadata."""
    input_path = "dags/data/ingestion/thermal_plants.json"
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    # Extract CSV URL from metadata (simplified)
    csv_url = data['resources'][0]['url']  # Assuming first resource is CSV
    subprocess.run(f"curl -o {output_path} {csv_url}", shell=True, check=True)

@task(retries=1, retry_delay_seconds=10)
def ingestion_end():
    """End the ingestion stage."""
    pass

@flow
def staging_pipeline():
    """Execute the staging-stage subgraph for transformation and persistence."""
    # Start the staging stage
    staging_start()
    
    # Run parallel tasks for data processing
    nuclear_clean_future = import_nuclear_clean_data.submit()
    thermal_clean_future = import_thermal_clean_data.submit()
    create_power_table_future = create_power_plants_table.submit()
    create_death_table_future = create_death_table.submit()
    
    # Process death data
    load_data_future = load_data_from_ingestion.submit(wait_for=[create_death_table_future])
    cleanse_data_future = cleanse_death_data.submit(wait_for=[load_data_future])
    emptiness_check_future = death_emptiness_check.submit(wait_for=[cleanse_data_future])
    
    # Conditional branch for death data persistence
    emptiness_result = emptiness_check_future.result()
    if emptiness_result:
        store_deaths_future = store_deaths_in_postgres.submit(wait_for=[emptiness_check_future])
        clean_tmp_future = clean_tmp_death_files.submit(wait_for=[store_deaths_future])
        clean_tmp_future.result()
    
    # Process plant data
    plant_sql_future = create_plant_persist_sql_query.submit(
        wait_for=[nuclear_clean_future, thermal_clean_future, create_power_table_future]
    )
    store_plants_future = store_plants_in_postgres.submit(wait_for=[plant_sql_future])
    store_plants_future.result()
    
    # End the staging stage
    staging_end()

@task(retries=1, retry_delay_seconds=10)
def staging_start():
    """Start the staging stage."""
    pass

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data():
    """Clean and transform nuclear plant data."""
    input_path = "dags/data/ingestion/nuclear.csv"
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    df = pd.read_csv(input_path)
    # Add cleaning logic here
    df.to_csv(output_path, index=False)

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data():
    """Clean and transform thermal plant data."""
    input_path = "dags/data/ingestion/thermal_plants_.csv"
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    df = pd.read_csv(input_path)
    # Add cleaning logic here
    df.to_csv(output_path, index=False)

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table."""
    sql_path = "dags/sql/create_power_plant_table.sql"
    
    with open(sql_path, 'r') as f:
        sql_query = f.read()
    
    conn = psycopg2.connect(POSTGRES_CONN_STRING)
    with conn.cursor() as cur:
        cur.execute(sql_query)
    conn.commit()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    sql_path = "dags/sql/create_death_table.sql"
    
    with open(sql_path, 'r') as f:
        sql_query = f.read()
    
    conn = psycopg2.connect(POSTGRES_CONN_STRING)
    with conn.cursor() as cur:
        cur.execute(sql_query)
    conn.commit()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion():
    """Load death-data files and track imports in Redis."""
    death_files = list(Path("dags/data/ingestion").glob("death_*.txt"))
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
    
    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
            r.rpush('death_raw', content)
            r.sadd('imported_death_files', str(file_path))

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data():
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
    city_geo_path = "dags/data/ingestion/city_geo_loc.csv"
    output_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    # Get death data from Redis
    death_data = r.lrange('death_raw', 0, -1)
    city_geo_df = pd.read_csv(city_geo_path)
    
    # Process data and generate SQL (simplified)
    with open(output_path, 'w') as f:
        f.write("INSERT INTO deaths VALUES\n")
        # Add actual data processing and SQL generation logic here

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check():
    """Decide whether death-data persistence should proceed."""
    sql_path = "dags/sql/tmp/death_insert.sql"
    
    with open(sql_path, 'r') as f:
        content = f.read()
    
    # Check if SQL file has meaningful content
    return len(content.strip()) > 50  # Simplified check

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres():
    """Insert death data into PostgreSQL."""
    sql_path = "dags/sql/tmp/death_insert.sql"
    
    with open(sql_path, 'r') as f:
        sql_query = f.read()
    
    conn = psycopg2.connect(POSTGRES_CONN_STRING)
    with conn.cursor() as cur:
        cur.execute(sql_query)
    conn.commit()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
    sql_path = "dags/sql/tmp/death_insert.sql"
    
    # Clean Redis
    r.delete('death_raw')
    r.delete('imported_death_files')
    
    # Clean SQL file
    if os.path.exists(sql_path):
        os.remove(sql_path)

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query():
    """Generate SQL insertion statements for plant data."""
    nuclear_path = "dags/data/staging/nuclear_clean_datas.csv"
    thermal_path = "dags/data/staging/thermal_plants_clean.csv"
    output_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    nuclear_df = pd.read_csv(nuclear_path)
    thermal_df = pd.read_csv(thermal_path)
    combined_df = pd.concat([nuclear_df, thermal_df])
    
    with open(output_path, 'w') as f:
        f.write("INSERT INTO power_plants VALUES\n")
        # Add actual SQL generation logic here

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres():
    """Insert plant data into PostgreSQL."""
    sql_path = "dags/sql/tmp/plant_insert.sql"
    
    with open(sql_path, 'r') as f:
        sql_query = f.read()
    
    conn = psycopg2.connect(POSTGRES_CONN_STRING)
    with conn.cursor() as cur:
        cur.execute(sql_query)
    conn.commit()
    conn.close()

@task(retries=1, retry_delay_seconds=10)
def staging_end():
    """End the staging stage."""
    pass

@flow
def global_dag():
    """Government Data Integration Pipeline."""
    # Schedule type: manual
    start_global()
    ingestion_pipeline()
    staging_pipeline()
    end_global()

if __name__ == '__main__':
    global_dag()