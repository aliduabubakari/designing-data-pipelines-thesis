from __future__ import annotations

import json
import os
import glob
import logging
from typing import List, Dict, Any

import requests
import pandas as pd
from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.redis.hooks.redis import RedisHook
from airflow.utils.task_group import TaskGroup

from datetime import datetime, timedelta

# Default arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
    "start_date": datetime(2023, 1, 1),
}

# Base directories
BASE_DIR = "/opt/airflow/dags"
DATA_DIR = os.path.join(BASE_DIR, "data")
INGESTION_DIR = os.path.join(DATA_DIR, "ingestion")
STAGING_DIR = os.path.join(DATA_DIR, "staging")
SQL_DIR = os.path.join(BASE_DIR, "sql")
SQL_TMP_DIR = os.path.join(SQL_DIR, "tmp")

# Ensure directories exist
os.makedirs(INGESTION_DIR, exist_ok=True)
os.makedirs(STAGING_DIR, exist_ok=True)
os.makedirs(SQL_TMP_DIR, exist_ok=True)


def extract_nuclear_data(**context):
    """Extract nuclear plant CSV data from metadata JSON."""
    json_file = os.path.join(INGESTION_DIR, "nuclear_plants.json")
    output_file = os.path.join(INGESTION_DIR, "nuclear.csv")
    
    with open(json_file, 'r') as f:
        data = json.load(f)
    
    # Find the CSV resource URL
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format') == 'csv' and 'nuclear' in resource.get('title', '').lower():
            csv_url = resource.get('url')
            break
    
    if csv_url:
        response = requests.get(csv_url)
        with open(output_file, 'w') as f:
            f.write(response.text)
        logging.info(f"Nuclear data saved to {output_file}")
    else:
        raise ValueError("No nuclear CSV resource found in metadata")


def fetch_death_resource_list(**context):
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_file = os.path.join(INGESTION_DIR, "death_resources.json")
    
    response = requests.get(url)
    with open(output_file, 'w') as f:
        json.dump(response.json(), f)
    
    logging.info(f"Death resources list saved to {output_file}")


def download_death_resources(**context):
    """Download death-data files from the resource list."""
    json_file = os.path.join(INGESTION_DIR, "death_resources.json")
    max_resources = 5
    
    with open(json_file, 'r') as f:
        data = json.load(f)
    
    resources = data.get('resources', [])[:max_resources]
    
    for i, resource in enumerate(resources):
        if resource.get('format') == 'txt':
            url = resource.get('url')
            if url:
                response = requests.get(url)
                output_file = os.path.join(INGESTION_DIR, f"death_{i}.txt")
                with open(output_file, 'w') as f:
                    f.write(response.text)
                logging.info(f"Downloaded death data to {output_file}")


def extract_thermal_data(**context):
    """Extract thermal plant CSV data from metadata JSON."""
    json_file = os.path.join(INGESTION_DIR, "thermal_plants.json")
    output_file = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    
    with open(json_file, 'r') as f:
        data = json.load(f)
    
    # Find the CSV resource URL
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format') == 'csv' and 'thermal' in resource.get('title', '').lower():
            csv_url = resource.get('url')
            break
    
    if csv_url:
        response = requests.get(csv_url)
        with open(output_file, 'w') as f:
            f.write(response.text)
        logging.info(f"Thermal data saved to {output_file}")
    else:
        raise ValueError("No thermal CSV resource found in metadata")


def clean_nuclear_data(**context):
    """Clean and transform nuclear plant data."""
    input_file = os.path.join(INGESTION_DIR, "nuclear.csv")
    output_file = os.path.join(STAGING_DIR, "nuclear_clean_datas.csv")
    
    df = pd.read_csv(input_file)
    # Basic cleaning - remove nulls, standardize columns
    df = df.dropna()
    df.to_csv(output_file, index=False)
    logging.info(f"Cleaned nuclear data saved to {output_file}")


def clean_thermal_data(**context):
    """Clean and transform thermal plant data."""
    input_file = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    output_file = os.path.join(STAGING_DIR, "thermal_plants_clean.csv")
    
    df = pd.read_csv(input_file)
    # Basic cleaning - remove nulls, standardize columns
    df = df.dropna()
    df.to_csv(output_file, index=False)
    logging.info(f"Cleaned thermal data saved to {output_file}")


def load_death_data_to_redis(**context):
    """Load death-data files and track imports in Redis."""
    redis_hook = RedisHook(redis_conn_id="redis_default")
    client = redis_hook.get_conn()
    
    death_files = glob.glob(os.path.join(INGESTION_DIR, "death_*.txt"))
    imported_files = []
    
    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
            # Store in Redis with file name as key
            key = f"death_raw:{os.path.basename(file_path)}"
            client.set(key, content)
            imported_files.append(os.path.basename(file_path))
    
    # Track imported files
    client.set("imported_death_files", json.dumps(imported_files))
    logging.info(f"Loaded {len(imported_files)} death files to Redis")


def cleanse_death_data(**context):
    """Process raw death data and generate SQL insertion statements."""
    redis_hook = RedisHook(redis_conn_id="redis_default")
    client = redis_hook.get_conn()
    
    city_geo_file = os.path.join(INGESTION_DIR, "city_geo_loc.csv")
    output_sql = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    
    # Get all death data from Redis
    death_data = []
    imported_files = json.loads(client.get("imported_death_files") or "[]")
    
    for filename in imported_files:
        key = f"death_raw:{filename}"
        content = client.get(key)
        if content:
            death_data.extend(content.decode('utf-8').split('\n'))
    
    # Generate SQL insert statements
    sql_statements = ["INSERT INTO deaths (name, date, location) VALUES"]
    values = []
    
    for line in death_data:
        if line.strip():
            # Simple parsing - adjust based on actual format
            parts = line.split(',')
            if len(parts) >= 3:
                values.append(f"('{parts[0]}', '{parts[1]}', '{parts[2]}')")
    
    if values:
        sql_statements.append(',\n'.join(values) + ';')
        
        with open(output_sql, 'w') as f:
            f.write('\n'.join(sql_statements))
        
        logging.info(f"Generated death insert SQL with {len(values)} records")
    else:
        # Create empty file
        with open(output_sql, 'w') as f:
            f.write("-- No death data to insert\n")


def check_death_emptiness(**context):
    """Decide whether death-data persistence should proceed."""
    sql_file = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    
    with open(sql_file, 'r') as f:
        content = f.read()
    
    if "No death data to insert" in content or not content.strip():
        return "staging_pipeline.staging_end"
    else:
        return "staging_pipeline.store_deaths_in_postgres"


def clean_tmp_death_files(**context):
    """Clean temporary death-data artifacts."""
    redis_hook = RedisHook(redis_conn_id="redis_default")
    client = redis_hook.get_conn()
    
    # Clear Redis keys
    imported_files = json.loads(client.get("imported_death_files") or "[]")
    for filename in imported_files:
        key = f"death_raw:{filename}"
        client.delete(key)
    
    client.delete("imported_death_files")
    
    # Remove SQL file
    sql_file = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    if os.path.exists(sql_file):
        os.remove(sql_file)
    
    logging.info("Cleaned temporary death files")


def generate_plant_sql(**context):
    """Generate SQL insertion statements for plant data."""
    nuclear_file = os.path.join(STAGING_DIR, "nuclear_clean_datas.csv")
    thermal_file = os.path.join(STAGING_DIR, "thermal_plants_clean.csv")
    output_sql = os.path.join(SQL_TMP_DIR, "plant_insert.sql")
    
    sql_statements = ["INSERT INTO power_plants (name, type, capacity, location) VALUES"]
    values = []
    
    # Process nuclear plants
    if os.path.exists(nuclear_file):
        df = pd.read_csv(nuclear_file)
        for _, row in df.iterrows():
            values.append(f"('{row.get('name', '')}', 'nuclear', {row.get('capacity', 0)}, '{row.get('location', '')}')")
    
    # Process thermal plants
    if os.path.exists(thermal_file):
        df = pd.read_csv(thermal_file)
        for _, row in df.iterrows():
            values.append(f"('{row.get('name', '')}', 'thermal', {row.get('capacity', 0)}, '{row.get('location', '')}')")
    
    if values:
        sql_statements.append(',\n'.join(values) + ';')
        
        with open(output_sql, 'w') as f:
            f.write('\n'.join(sql_statements))
        
        logging.info(f"Generated plant insert SQL with {len(values)} records")
    else:
        with open(output_sql, 'w') as f:
            f.write("-- No plant data to insert\n")


with DAG(
    dag_id="M4TTRX__data-eng-project__global_dag",
    dag_display_name="global_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["government_data", "etl"],
) as dag:
    
    # Top-level start and end markers
    start_global = PythonOperator(
        task_id="start_global",
        python_callable=lambda: logging.info("Starting global pipeline")
    )
    
    end_global = PythonOperator(
        task_id="end_global",
        python_callable=lambda: logging.info("Ending global pipeline")
    )
    
    # Ingestion pipeline task group
    with TaskGroup(group_id="ingestion_pipeline") as ingestion_pipeline:
        ingestion_start = PythonOperator(
            task_id="start",
            python_callable=lambda: logging.info("Starting ingestion pipeline")
        )
        
        get_city_code_geo = BashOperator(
            task_id="get_city_code_geo",
            bash_command=f"curl -o {os.path.join(INGESTION_DIR, 'city_geo_loc.csv')} "
                        f"https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
        )
        
        get_nuclear_json = BashOperator(
            task_id="get_nuclear_json",
            bash_command=f"curl -o {os.path.join(INGESTION_DIR, 'nuclear_plants.json')} "
                        f"https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
        )
        
        get_nuclear_data = PythonOperator(
            task_id="get_nuclear_data",
            python_callable=extract_nuclear_data
        )
        
        get_death_resource_list = PythonOperator(
            task_id="get_death_resource_list",
            python_callable=fetch_death_resource_list
        )
        
        get_death_resources = PythonOperator(
            task_id="get_death_resources",
            python_callable=download_death_resources
        )
        
        get_thermal_json = BashOperator(
            task_id="get_thermal_json",
            bash_command=f"curl -o {os.path.join(INGESTION_DIR, 'thermal_plants.json')} "
                        f"https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
        )
        
        get_thermal_data = PythonOperator(
            task_id="get_thermal_data",
            python_callable=extract_thermal_data
        )
        
        ingestion_end = PythonOperator(
            task_id="end",
            python_callable=lambda: logging.info("Ending ingestion pipeline")
        )
        
        # Set dependencies within ingestion pipeline
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data
        get_death_resource_list >> get_death_resources
        get_thermal_json >> get_thermal_data
        [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end
    
    # Staging pipeline task group
    with TaskGroup(group_id="staging_pipeline") as staging_pipeline:
        staging_start = PythonOperator(
            task_id="start",
            python_callable=lambda: logging.info("Starting staging pipeline")
        )
        
        import_nuclear_clean_data = PythonOperator(
            task_id="import_nuclear_clean_data",
            python_callable=clean_nuclear_data
        )
        
        import_thermal_clean_data = PythonOperator(
            task_id="import_thermal_clean_data",
            python_callable=clean_thermal_data
        )
        
        create_power_plants_table = PostgresOperator(
            task_id="create_power_plants_table",
            postgres_conn_id="postgres_default",
            sql=f"""
            CREATE TABLE IF NOT EXISTS power_plants (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255),
                type VARCHAR(50),
                capacity FLOAT,
                location VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        
        create_death_table = PostgresOperator(
            task_id="create_death_table",
            postgres_conn_id="postgres_default",
            sql=f"""
            CREATE TABLE IF NOT EXISTS deaths (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255),
                date DATE,
                location VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        
        load_data_from_ingestion = PythonOperator(
            task_id="load_data_from_ingestion",
            python_callable=load_death_data_to_redis
        )
        
        cleanse_death_data = PythonOperator(
            task_id="cleanse_death_data",
            python_callable=cleanse_death_data
        )
        
        death_emptiness_check = BranchPythonOperator(
            task_id="death_emptiness_check",
            python_callable=check_death_emptiness
        )
        
        store_deaths_in_postgres = PostgresOperator(
            task_id="store_deaths_in_postgres",
            postgres_conn_id="postgres_default",
            sql=f"{{{{ ti.xcom_pull(task_ids='staging_pipeline.cleanse_death_data') }}}}"
        )
        
        clean_tmp_death_files = PythonOperator(
            task_id="clean_tmp_death_files",
            python_callable=clean_tmp_death_files
        )
        
        create_plant_persist_sql_query = PythonOperator(
            task_id="create_plant_persist_sql_query",
            python_callable=generate_plant_sql
        )
        
        store_plants_in_postgres = PostgresOperator(
            task_id="store_plants_in_postgres",
            postgres_conn_id="postgres_default",
            sql=f"{{{{ ti.xcom_pull(task_ids='staging_pipeline.create_plant_persist_sql_query') }}}}"
        )
        
        staging_end = PythonOperator(
            task_id="staging_end",
            python_callable=lambda: logging.info("Ending staging pipeline")
        )
        
        # Set dependencies within staging pipeline
        staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
        import_nuclear_clean_data >> import_thermal_clean_data
        import_thermal_clean_data >> create_power_plants_table
        create_power_plants_table >> create_plant_persist_sql_query
        create_plant_persist_sql_query >> store_plants_in_postgres
        store_plants_in_postgres >> staging_end
        
        create_death_table >> load_data_from_ingestion
        load_data_from_ingestion >> cleanse_death_data
        cleanse_death_data >> death_emptiness_check
        death_emptiness_check >> [store_deaths_in_postgres, staging_end]
        store_deaths_in_postgres >> clean_tmp_death_files
        clean_tmp_death_files >> staging_end
    
    # Set top-level dependencies
    start_global >> ingestion_pipeline >> staging_pipeline >> end_global