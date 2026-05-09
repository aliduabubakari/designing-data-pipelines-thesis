import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Dict, Any

import requests
import pandas as pd
from redis import Redis

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

def download_city_geo_loc() -> None:
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = Path("dags/data/ingestion/city_geo_loc.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)

def extract_nuclear_data(**context) -> None:
    """Extract nuclear plant CSV data from metadata."""
    input_path = Path("dags/data/ingestion/nuclear_plants.json")
    output_path = Path("dags/data/ingestion/nuclear.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    # Find CSV resource in metadata
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear metadata")
    
    response = requests.get(csv_url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)

def fetch_death_resource_list() -> None:
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = Path("dags/data/ingestion/death_resources.json")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)

def download_death_resources(max_resource: int = 5) -> None:
    """Download death-data files from the resource list."""
    input_path = Path("dags/data/ingestion/death_resources.json")
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    # Get text file resources
    text_resources = []
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() in ['txt', 'csv']:
            text_resources.append(resource)
    
    # Download up to max_resource files
    for i, resource in enumerate(text_resources[:max_resource]):
        url = resource.get('url')
        if not url:
            continue
            
        output_path = Path(f"dags/data/ingestion/death_{i:03d}.txt")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        with open(output_path, 'wb') as f:
            f.write(response.content)

def extract_thermal_data(**context) -> None:
    """Extract thermal plant CSV data from metadata."""
    input_path = Path("dags/data/ingestion/thermal_plants.json")
    output_path = Path("dags/data/ingestion/thermal_plants_.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    # Find CSV resource in metadata
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in thermal metadata")
    
    response = requests.get(csv_url, timeout=30)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)

def clean_nuclear_data() -> None:
    """Clean and transform nuclear plant data."""
    input_path = Path("dags/data/ingestion/nuclear.csv")
    output_path = Path("dags/data/staging/nuclear_clean_datas.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    df = pd.read_csv(input_path)
    # Basic cleaning - remove duplicates, handle missing values
    df = df.drop_duplicates()
    df = df.fillna('')
    
    df.to_csv(output_path, index=False)

def clean_thermal_data() -> None:
    """Clean and transform thermal plant data."""
    input_path = Path("dags/data/ingestion/thermal_plants_.csv")
    output_path = Path("dags/data/staging/thermal_plants_clean.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    df = pd.read_csv(input_path)
    # Basic cleaning - remove duplicates, handle missing values
    df = df.drop_duplicates()
    df = df.fillna('')
    
    df.to_csv(output_path, index=False)

def load_death_data_to_redis() -> None:
    """Load death-data files and track imports in Redis."""
    import glob
    
    redis_client = Redis(host='redis', port=6379, db=0)
    
    # Find all death files
    death_files = glob.glob("dags/data/ingestion/death_*.txt")
    
    # Store file list in Redis
    redis_client.delete('imported_death_files')
    for file_path in death_files:
        redis_client.sadd('imported_death_files', file_path)
        
        # Read and store file content
        with open(file_path, 'r') as f:
            content = f.read()
            redis_key = f"death_raw:{os.path.basename(file_path)}"
            redis_client.set(redis_key, content)

def cleanse_death_data() -> None:
    """Process raw death data and generate SQL insertion statements."""
    import glob
    
    redis_client = Redis(host='redis', port=6379, db=0)
    
    # Get imported files from Redis
    imported_files = redis_client.smembers('imported_death_files')
    
    # Read city geo data
    city_df = pd.read_csv("dags/data/ingestion/city_geo_loc.csv")
    
    sql_statements = []
    sql_statements.append("INSERT INTO deaths (date, city_code, deaths_count) VALUES")
    
    # Process each death file
    for file_bytes in imported_files:
        file_path = file_bytes.decode('utf-8')
        
        # Get content from Redis
        redis_key = f"death_raw:{os.path.basename(file_path)}"
        content = redis_client.get(redis_key)
        
        if content:
            # Parse death data (simplified example)
            lines = content.decode('utf-8').split('\n')
            for line in lines:
                if line.strip():
                    # Example parsing - adjust based on actual format
                    parts = line.split(',')
                    if len(parts) >= 3:
                        date = parts[0].strip()
                        city_code = parts[1].strip()
                        deaths = parts[2].strip()
                        
                        sql_statements.append(f"  ('{date}', '{city_code}', {deaths}),")
    
    # Remove trailing comma from last line
    if len(sql_statements) > 1:
        sql_statements[-1] = sql_statements[-1].rstrip(',')
    
    # Write SQL to file
    output_path = Path("dags/sql/tmp/death_insert.sql")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))

def check_death_data_empty(**context) -> str:
    """Decide whether death-data persistence should proceed."""
    sql_file = Path("dags/sql/tmp/death_insert.sql")
    
    if not sql_file.exists():
        return "staging_pipeline.staging_end"
    
    with open(sql_file, 'r') as f:
        content = f.read()
    
    # Check if there's actual data (more than just the INSERT statement)
    lines = content.strip().split('\n')
    if len(lines) <= 1:
        return "staging_pipeline.staging_end"
    
    return "staging_pipeline.store_deaths_in_postgres"

def clean_tmp_death_files() -> None:
    """Clean temporary death-data artifacts."""
    redis_client = Redis(host='redis', port=6379, db=0)
    
    # Clean Redis keys
    imported_files = redis_client.smembers('imported_death_files')
    for file_bytes in imported_files:
        file_path = file_bytes.decode('utf-8')
        redis_key = f"death_raw:{os.path.basename(file_path)}"
        redis_client.delete(redis_key)
    
    redis_client.delete('imported_death_files')
    
    # Clean SQL file
    sql_file = Path("dags/sql/tmp/death_insert.sql")
    if sql_file.exists():
        sql_file.unlink()

def create_plant_insert_sql() -> None:
    """Generate SQL insertion statements for plant data."""
    nuclear_path = Path("dags/data/staging/nuclear_clean_datas.csv")
    thermal_path = Path("dags/data/staging/thermal_plants_clean.csv")
    
    nuclear_df = pd.read_csv(nuclear_path)
    thermal_df = pd.read_csv(thermal_path)
    
    # Combine dataframes
    combined_df = pd.concat([nuclear_df, thermal_df], ignore_index=True)
    
    sql_statements = []
    sql_statements.append("INSERT INTO power_plants (name, type, capacity, location) VALUES")
    
    for _, row in combined_df.iterrows():
        # Extract relevant columns (adjust based on actual schema)
        name = str(row.get('name', '')).replace("'", "''")
        plant_type = str(row.get('type', '')).replace("'", "''")
        capacity = row.get('capacity', 0)
        location = str(row.get('location', '')).replace("'", "''")
        
        sql_statements.append(f"  ('{name}', '{plant_type}', {capacity}, '{location}'),")
    
    # Remove trailing comma from last line
    if len(sql_statements) > 1:
        sql_statements[-1] = sql_statements[-1].rstrip(',')
    
    # Write SQL to file
    output_path = Path("dags/sql/tmp/plant_insert.sql")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(sql_statements))

with DAG(
    dag_id='M4TTRX__data-eng-project__global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['government_data', 'etl'],
) as dag:
    
    start_global = EmptyOperator(task_id='start_global')
    end_global = EmptyOperator(task_id='end_global')
    
    with TaskGroup('ingestion_pipeline') as ingestion_pipeline:
        ingestion_start = EmptyOperator(task_id='start')
        ingestion_end = EmptyOperator(task_id='end')
        
        get_city_code_geo = PythonOperator(
            task_id='get_city_code_geo',
            python_callable=download_city_geo_loc,
        )
        
        get_nuclear_json = BashOperator(
            task_id='get_nuclear_json',
            bash_command='curl -s -o dags/data/ingestion/nuclear_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"',
        )
        
        get_nuclear_data = PythonOperator(
            task_id='get_nuclear_data',
            python_callable=extract_nuclear_data,
        )
        
        get_death_resource_list = PythonOperator(
            task_id='get_death_resource_list',
            python_callable=fetch_death_resource_list,
        )
        
        get_death_resources = PythonOperator(
            task_id='get_death_resources',
            python_callable=download_death_resources,
        )
        
        get_thermal_json = BashOperator(
            task_id='get_thermal_json',
            bash_command='curl -s -o dags/data/ingestion/thermal_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"',
        )
        
        get_thermal_data = PythonOperator(
            task_id='get_thermal_data',
            python_callable=extract_thermal_data,
        )
        
        # Set up dependencies within ingestion pipeline
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data
        get_death_resource_list >> get_death_resources
        get_thermal_json >> get_thermal_data
        
        [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end
    
    with TaskGroup('staging_pipeline') as staging_pipeline:
        staging_start = EmptyOperator(task_id='start')
        staging_end = EmptyOperator(task_id='staging_end')
        
        import_nuclear_clean_data = PythonOperator(
            task_id='import_nuclear_clean_data',
            python_callable=clean_nuclear_data,
        )
        
        import_thermal_clean_data = PythonOperator(
            task_id='import_thermal_clean_data',
            python_callable=clean_thermal_data,
        )
        
        create_power_plants_table = PostgresOperator(
            task_id='create_power_plants_table',
            postgres_conn_id='postgres_default',
            sql="""
                CREATE TABLE IF NOT EXISTS power_plants (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255),
                    type VARCHAR(50),
                    capacity FLOAT,
                    location VARCHAR(255),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """,
        )
        
        create_death_table = PostgresOperator(
            task_id='create_death_table',
            postgres_conn_id='postgres_default',
            sql="""
                CREATE TABLE IF NOT EXISTS deaths (
                    id SERIAL PRIMARY KEY,
                    date DATE,
                    city_code VARCHAR(10),
                    deaths_count INTEGER,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """,
        )
        
        load_data_from_ingestion = PythonOperator(
            task_id='load_data_from_ingestion',
            python_callable=load_death_data_to_redis,
        )
        
        cleanse_death_data_op = PythonOperator(
            task_id='cleanse_death_data',
            python_callable=cleanse_death_data,
        )
        
        death_emptiness_check = BranchPythonOperator(
            task_id='death_emptiness_check',
            python_callable=check_death_data_empty,
        )
        
        store_deaths_in_postgres = PostgresOperator(
            task_id='store_deaths_in_postgres',
            postgres_conn_id='postgres_default',
            sql="dags/sql/tmp/death_insert.sql",
        )
        
        clean_tmp_death_files = PythonOperator(
            task_id='clean_tmp_death_files',
            python_callable=clean_tmp_death_files,
        )
        
        create_plant_persist_sql_query = PythonOperator(
            task_id='create_plant_persist_sql_query',
            python_callable=create_plant_insert_sql,
        )
        
        store_plants_in_postgres = PostgresOperator(
            task_id='store_plants_in_postgres',
            postgres_conn_id='postgres_default',
            sql="dags/sql/tmp/plant_insert.sql",
        )
        
        # Set up dependencies within staging pipeline
        staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
        import_nuclear_clean_data >> import_thermal_clean_data
        import_thermal_clean_data >> create_power_plants_table
        create_power_plants_table >> create_plant_persist_sql_query
        create_plant_persist_sql_query >> store_plants_in_postgres
        store_plants_in_postgres >> staging_end
        
        create_death_table >> load_data_from_ingestion
        load_data_from_ingestion >> cleanse_death_data_op
        cleanse_death_data_op >> death_emptiness_check
        death_emptiness_check >> [store_deaths_in_postgres, staging_end]
        store_deaths_in_postgres >> clean_tmp_death_files
        clean_tmp_death_files >> staging_end
    
    # Set up top-level dependencies
    start_global >> ingestion_pipeline
    ingestion_pipeline >> staging_pipeline
    staging_pipeline >> end_global