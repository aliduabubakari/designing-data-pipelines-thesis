import json
import os
import subprocess
from pathlib import Path
from typing import List, Dict, Any

import pandas as pd
import requests
import redis
from prefect import flow, task
from prefect_sqlalchemy import SqlAlchemyConnector
from prefect.blocks.system import Secret


@task(retries=1, retry_delay_seconds=10)
def start_global():
    """Start the top-level pipeline."""
    print("Starting global pipeline")
    return "start_token"


@task(retries=1, retry_delay_seconds=10)
def end_global():
    """Mark completion of the top-level pipeline."""
    print("Global pipeline completed")
    return "end_token"


@task(retries=1, retry_delay_seconds=10)
def ingestion_pipeline_start():
    """Start the ingestion stage."""
    print("Starting ingestion pipeline")
    return "ingestion_start_token"


@task(retries=1, retry_delay_seconds=10)
def ingestion_pipeline_end():
    """End the ingestion stage."""
    print("Ingestion pipeline completed")
    return "ingestion_end_token"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = Path("dags/data/ingestion/city_geo_loc.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    command = f"curl -L -o {output_path} {url}"
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise RuntimeError(f"Failed to download city geo data: {result.stderr}")
    
    print(f"Downloaded city geo data to {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = Path("dags/data/ingestion/nuclear_plants.json")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    command = f"curl -L -o {output_path} {url}"
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise RuntimeError(f"Failed to download nuclear metadata: {result.stderr}")
    
    print(f"Downloaded nuclear metadata to {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: str):
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, 'r') as f:
        metadata = json.load(f)
    
    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format') == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear metadata")
    
    output_path = Path("dags/data/ingestion/nuclear.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    print(f"Downloaded nuclear data to {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = Path("dags/data/ingestion/death_resources.json")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    
    print(f"Downloaded death resource list to {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resources_path: str, max_resource: int = 5):
    """Download death-data files from the resource list."""
    with open(death_resources_path, 'r') as f:
        metadata = json.load(f)
    
    downloaded_files = []
    resources = metadata.get('resources', [])[:max_resource]
    
    for i, resource in enumerate(resources):
        if resource.get('format') == 'txt':
            url = resource.get('url')
            output_path = Path(f"dags/data/ingestion/death_{i:03d}.txt")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            
            response = requests.get(url)
            response.raise_for_status()
            
            with open(output_path, 'wb') as f:
                f.write(response.content)
            
            downloaded_files.append(str(output_path))
            print(f"Downloaded death data to {output_path}")
    
    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = Path("dags/data/ingestion/thermal_plants.json")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    command = f"curl -L -o {output_path} {url}"
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        raise RuntimeError(f"Failed to download thermal metadata: {result.stderr}")
    
    print(f"Downloaded thermal metadata to {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: str):
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, 'r') as f:
        metadata = json.load(f)
    
    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format') == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in thermal metadata")
    
    output_path = Path("dags/data/ingestion/thermal_plants_.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_path, 'wb') as f:
        f.write(response.content)
    
    print(f"Downloaded thermal data to {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def staging_pipeline_start():
    """Start the staging stage."""
    print("Starting staging pipeline")
    return "staging_start_token"


@task(retries=1, retry_delay_seconds=10)
def staging_pipeline_end():
    """End the staging stage."""
    print("Staging pipeline completed")
    return "staging_end_token"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_path: str):
    """Clean and transform nuclear plant data."""
    df = pd.read_csv(nuclear_csv_path)
    
    output_path = Path("dags/data/staging/nuclear_clean_datas.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    df_clean = df.copy()
    df_clean.columns = [col.strip().lower().replace(' ', '_') for col in df_clean.columns]
    
    df_clean.to_csv(output_path, index=False)
    print(f"Cleaned nuclear data saved to {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_path: str):
    """Clean and transform thermal plant data."""
    df = pd.read_csv(thermal_csv_path)
    
    output_path = Path("dags/data/staging/thermal_plants_clean.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    df_clean = df.copy()
    df_clean.columns = [col.strip().lower().replace(' ', '_') for col in df_clean.columns]
    
    df_clean.to_csv(output_path, index=False)
    print(f"Cleaned thermal data saved to {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table."""
    sql_path = Path("dags/sql/create_power_plant_table.sql")
    sql_path.parent.mkdir(parents=True, exist_ok=True)
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity_mw DECIMAL(10,2),
        location VARCHAR(255),
        region VARCHAR(100),
        department VARCHAR(10),
        latitude DECIMAL(9,6),
        longitude DECIMAL(9,6),
        operational_year INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    with open(sql_path, 'w') as f:
        f.write(create_table_sql)
    
    sqlalchemy_block = SqlAlchemyConnector.load("postgres_default")
    with sqlalchemy_block.get_connection(begin=False) as conn:
        conn.execute(create_table_sql)
    
    print("Created power_plants table")
    return "power_plants_table_created"


@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    sql_path = Path("dags/sql/create_death_table.sql")
    sql_path.parent.mkdir(parents=True, exist_ok=True)
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        record_id VARCHAR(100),
        date_of_death DATE,
        age INTEGER,
        gender VARCHAR(10),
        city_code VARCHAR(10),
        department VARCHAR(10),
        region VARCHAR(100),
        cause_of_death VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    with open(sql_path, 'w') as f:
        f.write(create_table_sql)
    
    sqlalchemy_block = SqlAlchemyConnector.load("postgres_default")
    with sqlalchemy_block.get_connection(begin=False) as conn:
        conn.execute(create_table_sql)
    
    print("Created deaths table")
    return "deaths_table_created"


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[str]):
    """Load death-data files and track imports in Redis."""
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    all_data = []
    imported_files = []
    
    for file_path in death_files:
        with open(file_path, 'r', encoding='utf-8') as f:
            content = f.read()
            all_data.append(content)
        
        imported_files.append(file_path)
        print(f"Loaded death data from {file_path}")
    
    redis_client.set("death_raw", json.dumps(all_data))
    redis_client.set("imported_death_files", json.dumps(imported_files))
    
    print("Death data loaded to Redis")
    return "death_data_loaded"


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: str):
    """Process raw death data and generate SQL insertion statements."""
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    death_raw = redis_client.get("death_raw")
    if not death_raw:
        raise ValueError("No death data found in Redis")
    
    death_data = json.loads(death_raw)
    
    city_geo_df = pd.read_csv(city_geo_path)
    
    output_path = Path("dags/sql/tmp/death_insert.sql")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    insert_statements = []
    for i, raw_text in enumerate(death_data):
        lines = raw_text.strip().split('\n')
        for line in lines:
            if line.strip():
                parts = line.split('|')
                if len(parts) >= 5:
                    record_id = parts[0]
                    date_of_death = parts[1]
                    age = parts[2]
                    gender = parts[3]
                    city_code = parts[4]
                    
                    insert_sql = f"""
                    INSERT INTO deaths (record_id, date_of_death, age, gender, city_code)
                    VALUES ('{record_id}', '{date_of_death}', {age if age else 'NULL'}, 
                            '{gender}', '{city_code}');
                    """
                    insert_statements.append(insert_sql)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    print(f"Generated death insert SQL at {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(death_sql_path: str):
    """Decide whether death-data persistence should proceed."""
    with open(death_sql_path, 'r') as f:
        content = f.read()
    
    if not content.strip():
        print("Death SQL file is empty, skipping persistence")
        return False
    
    line_count = len([line for line in content.split('\n') if line.strip()])
    print(f"Death SQL file contains {line_count} insert statements")
    return line_count > 0


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(death_sql_path: str):
    """Insert death data into PostgreSQL."""
    with open(death_sql_path, 'r') as f:
        sql_statements = f.read()
    
    if not sql_statements.strip():
        print("No SQL statements to execute")
        return "no_deaths_to_insert"
    
    sqlalchemy_block = SqlAlchemyConnector.load("postgres_default")
    with sqlalchemy_block.get_connection(begin=False) as conn:
        for statement in sql_statements.split(';'):
            if statement.strip():
                conn.execute(statement)
    
    print("Death data inserted into PostgreSQL")
    return "deaths_inserted"


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    redis_client.delete("death_raw")
    redis_client.delete("imported_death_files")
    
    tmp_sql_path = Path("dags/sql/tmp/death_insert.sql")
    if tmp_sql_path.exists():
        tmp_sql_path.unlink()
    
    print("Cleaned temporary death files")
    return "death_files_cleaned"


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(
    thermal_clean_path: str,
    nuclear_clean_path: str
):
    """Generate SQL insertion statements for plant data."""
    thermal_df = pd.read_csv(thermal_clean_path)
    nuclear_df = pd.read_csv(nuclear_clean_path)
    
    output_path = Path("dags/sql/tmp/plant_insert.sql")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    insert_statements = []
    
    for _, row in thermal_df.iterrows():
        insert_sql = f"""
        INSERT INTO power_plants (name, type, capacity_mw, location, region, department)
        VALUES ('{row.get('name', '')}', 'thermal', 
                {row.get('capacity_mw', 0) if pd.notna(row.get('capacity_mw')) else 0},
                '{row.get('location', '')}', '{row.get('region', '')}', 
                '{row.get('department', '')}');
        """
        insert_statements.append(insert_sql)
    
    for _, row in nuclear_df.iterrows():
        insert_sql = f"""
        INSERT INTO power_plants (name, type, capacity_mw, location, region, department)
        VALUES ('{row.get('name', '')}', 'nuclear', 
                {row.get('capacity_mw', 0) if pd.notna(row.get('capacity_mw')) else 0},
                '{row.get('location', '')}', '{row.get('region', '')}', 
                '{row.get('department', '')}');
        """
        insert_statements.append(insert_sql)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    print(f"Generated plant insert SQL at {output_path}")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(plant_sql_path: str):
    """Insert plant data into PostgreSQL."""
    with open(plant_sql_path, 'r') as f:
        sql_statements = f.read()
    
    sqlalchemy_block = SqlAlchemyConnector.load("postgres_default")
    with sqlalchemy_block.get_connection(begin=False) as conn:
        for statement in sql_statements.split(';'):
            if statement.strip():
                conn.execute(statement)
    
    print("Plant data inserted into PostgreSQL")
    return "plants_inserted"


@flow(name="ingestion_pipeline")
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    start_token = ingestion_pipeline_start()
    
    city_geo_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_resources_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()
    
    nuclear_data_future = get_nuclear_data.submit(nuclear_json_future)
    death_resources_download_future = get_death_resources.submit(death_resources_future)
    thermal_data_future = get_thermal_data.submit(thermal_json_future)
    
    results = [
        nuclear_data_future,
        death_resources_download_future,
        thermal_data_future,
        city_geo_future
    ]
    
    for future in results:
        future.result()
    
    end_token = ingestion_pipeline_end()
    return {
        "city_geo": city_geo_future.result(),
        "nuclear_data": nuclear_data_future.result(),
        "death_files": death_resources_download_future.result(),
        "thermal_data": thermal_data_future.result(),
        "end_token": end_token
    }


@flow(name="staging_pipeline")
def staging_pipeline(ingestion_results: Dict[str, Any]):
    """Execute the staging-stage subgraph for transformation and persistence."""
    start_token = staging_pipeline_start()
    
    nuclear_clean_future = import_nuclear_clean_data.submit(ingestion_results["nuclear_data"])
    thermal_clean_future = import_thermal_clean_data.submit(ingestion_results["thermal_data"])
    create_power_table_future = create_power_plants_table.submit()
    create_death_table_future = create_death_table.submit()
    
    thermal_clean_future.wait()
    
    load_data_future = load_data_from_ingestion.submit(ingestion_results["death_files"])
    load_data_future.wait()
    
    cleanse_death_future = cleanse_death_data.submit(ingestion_results["city_geo"])
    cleanse_death_future.wait()
    
    emptiness_check_result = death_emptiness_check.submit(cleanse_death_future).result()
    
    if emptiness_check_result:
        store_deaths_future = store_deaths_in_postgres.submit(cleanse_death_future)
        clean_tmp_future = clean_tmp_death_files.submit()
        store_deaths_future.wait()
        clean_tmp_future.wait()
    
    create_power_table_future.wait()
    
    plant_sql_future = create_plant_persist_sql_query.submit(
        thermal_clean_future,
        nuclear_clean_future
    )
    plant_sql_future.wait()
    
    store_plants_future = store_plants_in_postgres.submit(plant_sql_future)
    store_plants_future.wait()
    
    end_token = staging_pipeline_end()
    return {
        "staging_complete": True,
        "end_token": end_token
    }


@flow(name="global_dag")
def global_dag():
    """Process French government death-record and power-plant data."""
    # Schedule type: manual - deployment scheduling would be configured separately
    print("Starting global_dag pipeline")
    
    start_token = start_global()
    
    ingestion_results = ingestion_pipeline()
    
    staging_results = staging_pipeline(ingestion_results)
    
    end_token = end_global()
    
    print("Global pipeline execution completed")
    return {
        "ingestion": ingestion_results,
        "staging": staging_results,
        "global_end": end_token
    }


if __name__ == "__main__":
    global_dag()