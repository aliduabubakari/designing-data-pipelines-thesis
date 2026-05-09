from prefect import flow, task
from prefect.tasks import shell, sql
from prefect import get_run_logger
import requests
import json
import os
import subprocess
import redis
import pandas as pd
from typing import List

# Shell command tasks
@task(retries=1, retry_delay_seconds=10)
def run_shell_command(cmd: str):
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        raise Exception(f"Command failed: {result.stderr}")
    return result.stdout

# HTTP request tasks
@task(retries=1, retry_delay_seconds=10)
def http_get_request(url: str):
    response = requests.get(url)
    response.raise_for_status()
    return response.json()

# SQL execution tasks
@task(retries=1, retry_delay_seconds=10)
def execute_sql_query(query: str, db_conn_str: str):
    # Assuming PostgreSQL connection
    # Implementation would use appropriate database library
    pass

# Python callable tasks
@task(retries=1, retry_delay_seconds=10)
def extract_csv_from_json(json_path: str, output_path: str):
    with open(json_path, 'r') as f:
        data = json.load(f)
    # Extract CSV URL and download
    csv_url = data['resources'][0]['url']  # Simplified assumption
    response = requests.get(csv_url)
    with open(output_path, 'wb') as f:
        f.write(response.content)

@task(retries=1, retry_delay_seconds=10)
def download_death_resources(resource_list_path: str, max_resources: int = 5):
    with open(resource_list_path, 'r') as f:
        resources = json.load(f)
    for i, resource in enumerate(resources['resources'][:max_resources]):
        response = requests.get(resource['url'])
        with open(f"dags/data/ingestion/death_{i}.txt", 'wb') as f:
            f.write(response.content)

@task(retries=1, retry_delay_seconds=10)
def clean_plant_data(input_path: str, output_path: str):
    df = pd.read_csv(input_path)
    # Perform cleaning operations
    df_clean = df.dropna()
    df_clean.to_csv(output_path, index=False)

@task(retries=1, retry_delay_seconds=10)
def load_death_data_to_redis(death_files_pattern: str):
    r = redis.Redis(host='redis', port=6379)
    death_files = glob.glob(death_files_pattern)
    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
        r.set(f"death_raw:{os.path.basename(file_path)}", content)
        r.sadd("imported_death_files", os.path.basename(file_path))

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_key_pattern: str, city_geo_path: str, output_sql_path: str):
    r = redis.Redis(host='redis', port=6379)
    city_geo_df = pd.read_csv(city_geo_path)
    
    death_keys = r.keys(redis_key_pattern + "*")
    all_death_data = []
    
    for key in death_keys:
        data = r.get(key).decode()
        # Process death data and join with city geo data
        # Generate SQL insert statements
        
    with open(output_sql_path, 'w') as f:
        f.write("INSERT INTO deaths VALUES ...")

@task(retries=1, retry_delay_seconds=10)
def check_death_data_empty(sql_file_path: str) -> bool:
    with open(sql_file_path, 'r') as f:
        content = f.read()
    return len(content.strip()) == 0

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_key_pattern: str, sql_file_path: str):
    r = redis.Redis(host='redis', port=6379)
    death_keys = r.keys(redis_key_pattern + "*")
    for key in death_keys:
        r.delete(key)
    r.delete("imported_death_files")
    os.remove(sql_file_path)

@task(retries=1, retry_delay_seconds=10)
def generate_plant_sql_query(thermal_path: str, nuclear_path: str, output_sql_path: str):
    thermal_df = pd.read_csv(thermal_path)
    nuclear_df = pd.read_csv(nuclear_path)
    combined_df = pd.concat([thermal_df, nuclear_df])
    
    with open(output_sql_path, 'w') as f:
        for _, row in combined_df.iterrows():
            f.write(f"INSERT INTO power_plants VALUES ({row.to_list()});\n")

# Sub-flows
@flow
def ingestion_pipeline():
    logger = get_run_logger()
    logger.info("Starting ingestion pipeline")
    
    # Parallel downloads
    city_geo_future = run_shell_command.submit(
        "curl -o dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    )
    nuclear_json_future = run_shell_command.submit(
        "curl -o dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    )
    thermal_json_future = run_shell_command.submit(
        "curl -o dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    )
    death_resource_future = http_get_request.submit("https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5")
    
    # Wait for all downloads
    city_geo_future.result()
    nuclear_json_future.result()
    thermal_json_future.result()
    death_resource_result = death_resource_future.result()
    
    # Save death resource list
    with open("dags/data/ingestion/death_resources.json", 'w') as f:
        json.dump(death_resource_result, f)
    
    # Process downloaded data
    nuclear_data_future = extract_csv_from_json.submit(
        "dags/data/ingestion/nuclear_plants.json",
        "dags/data/ingestion/nuclear.csv"
    )
    thermal_data_future = extract_csv_from_json.submit(
        "dags/data/ingestion/thermal_plants.json",
        "dags/data/ingestion/thermal_plants_.csv"
    )
    death_resources_future = download_death_resources.submit(
        "dags/data/ingestion/death_resources.json"
    )
    
    # Wait for processing
    nuclear_data_future.result()
    thermal_data_future.result()
    death_resources_future.result()
    
    logger.info("Ingestion pipeline completed")

@flow
def staging_pipeline():
    logger = get_run_logger()
    logger.info("Starting staging pipeline")
    
    # Clean plant data
    nuclear_clean_future = clean_plant_data.submit(
        "dags/data/ingestion/nuclear.csv",
        "dags/data/staging/nuclear_clean_datas.csv"
    )
    thermal_clean_future = clean_plant_data.submit(
        "dags/data/ingestion/thermal_plants_.csv",
        "dags/data/staging/thermal_plants_clean.csv"
    )
    
    # Wait for cleaning
    nuclear_clean_future.result()
    thermal_clean_future.result()
    
    # Create tables
    create_plants_table_future = execute_sql_query.submit(
        "CREATE TABLE IF NOT EXISTS power_plants (...)",
        "postgres_default"
    )
    create_death_table_future = execute_sql_query.submit(
        "CREATE TABLE IF NOT EXISTS deaths (...)",
        "postgres_default"
    )
    
    # Wait for table creation
    create_plants_table_future.result()
    create_death_table_future.result()
    
    # Process death data
    load_death_data = load_death_data_to_redis.submit("dags/data/ingestion/death_*.txt")
    load_death_data.result()
    
    cleanse_death_data_future = cleanse_death_data.submit(
        "death_raw:",
        "dags/data/ingestion/city_geo_loc.csv",
        "dags/sql/tmp/death_insert.sql"
    )
    cleanse_death_data_future.result()
    
    # Check if death data is empty
    is_empty = check_death_data_empty("dags/sql/tmp/death_insert.sql")
    
    if not is_empty:
        store_deaths = execute_sql_query.submit(
            "dags/sql/tmp/death_insert.sql",
            "postgres_default"
        )
        store_deaths.result()
        clean_tmp_death_files.submit("death_raw:", "dags/sql/tmp/death_insert.sql")
    
    # Process plant data
    generate_plant_sql = generate_plant_sql_query.submit(
        "dags/data/staging/thermal_plants_clean.csv",
        "dags/data/staging/nuclear_clean_datas.csv",
        "dags/sql/tmp/plant_insert.sql"
    )
    generate_plant_sql.result()
    
    store_plants = execute_sql_query.submit(
        "dags/sql/tmp/plant_insert.sql",
        "postgres_default"
    )
    store_plants.result()
    
    logger.info("Staging pipeline completed")

# Main flow
@flow
def global_dag():
    logger = get_run_logger()
    logger.info("Starting global pipeline")
    
    # Execute ingestion pipeline
    ingestion_pipeline()
    
    # Execute staging pipeline
    staging_pipeline()
    
    logger.info("Global pipeline completed")

if __name__ == "__main__":
    # Manual execution - scheduling would be configured via deployment
    global_dag()