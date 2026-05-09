import os
import json
import subprocess
import requests
import pandas as pd
import redis
import psycopg2
from pathlib import Path
from typing import List, Dict, Any, Optional
from prefect import flow, task


@task(retries=1, retry_delay_seconds=10)
def start_global():
    """Start the top-level pipeline."""
    return "pipeline_started"


@task(retries=1, retry_delay_seconds=10)
def end_global():
    """Mark completion of the top-level pipeline."""
    return "pipeline_completed"


@flow(name="ingestion_pipeline")
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    # Start ingestion stage
    start_task = ingestion_start.submit()
    
    # Parallel downloads
    city_geo_task = get_city_code_geo.submit()
    nuclear_json_task = get_nuclear_json.submit()
    death_resource_task = get_death_resource_list.submit()
    thermal_json_task = get_thermal_json.submit()
    
    # Process downloaded data
    nuclear_data_task = get_nuclear_data.submit(wait_for=[nuclear_json_task])
    death_resources_task = get_death_resources.submit(wait_for=[death_resource_task])
    thermal_data_task = get_thermal_data.submit(wait_for=[thermal_json_task])
    
    # Wait for all tasks to complete
    ingestion_end.submit(wait_for=[
        city_geo_task, nuclear_data_task, death_resources_task, thermal_data_task
    ])


@task(retries=1, retry_delay_seconds=10)
def ingestion_start():
    """Start the ingestion stage."""
    return "ingestion_started"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / "city_geo_loc.csv"
    
    subprocess.run(["curl", "-o", str(output_file), url], check=True)
    return str(output_file)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / "nuclear_plants.json"
    
    subprocess.run(["curl", "-o", str(output_file), url], check=True)
    return str(output_file)


@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: str):
    """Extract nuclear plant CSV data from metadata."""
    with open(nuclear_json_path, 'r') as f:
        data = json.load(f)
    
    # Find the CSV resource in the metadata
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear plants metadata")
    
    output_dir = Path("dags/data/ingestion")
    output_file = output_dir / "nuclear.csv"
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_file, 'wb') as f:
        f.write(response.content)
    
    return str(output_file)


@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / "death_resources.json"
    
    response = requests.get(url)
    response.raise_for_status()
    
    with open(output_file, 'w') as f:
        json.dump(response.json(), f)
    
    return str(output_file)


@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resources_path: str, max_resource: int = 5):
    """Download death-data files from the resource list."""
    with open(death_resources_path, 'r') as f:
        data = json.load(f)
    
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    
    downloaded_files = []
    for i, resource in enumerate(data.get('resources', [])[:max_resource]):
        if resource.get('format', '').lower() == 'txt':
            url = resource.get('url')
            if url:
                filename = f"death_{i}.txt"
                output_file = output_dir / filename
                
                response = requests.get(url)
                response.raise_for_status()
                
                with open(output_file, 'wb') as f:
                    f.write(response.content)
                
                downloaded_files.append(str(output_file))
    
    return downloaded_files


@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_dir = Path("dags/data/ingestion")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / "thermal_plants.json"
    
    subprocess.run(["curl", "-o", str(output_file), url], check=True)
    return str(output_file)


@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: str):
    """Extract thermal plant CSV data from metadata."""
    with open(thermal_json_path, 'r') as f:
        data = json.load(f)
    
    # Find the CSV resource in the metadata
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if not csv_url:
        raise ValueError("No CSV resource found in thermal plants metadata")
    
    output_dir = Path("dags/data/ingestion")
    output_file = output_dir / "thermal_plants_.csv"
    
    response = requests.get(csv_url)
    response.raise_for_status()
    
    with open(output_file, 'wb') as f:
        f.write(response.content)
    
    return str(output_file)


@task(retries=1, retry_delay_seconds=10)
def ingestion_end():
    """End the ingestion stage."""
    return "ingestion_completed"


@flow(name="staging_pipeline")
def staging_pipeline():
    """Execute the staging-stage subgraph for transformation and persistence."""
    # Start staging stage
    start_task = staging_start.submit()
    
    # Process power plants data
    nuclear_clean_task = import_nuclear_clean_data.submit()
    thermal_clean_task = import_thermal_clean_data.submit(wait_for=[nuclear_clean_task])
    
    # Create tables
    power_plants_table_task = create_power_plants_table.submit(wait_for=[thermal_clean_task])
    death_table_task = create_death_table.submit(wait_for=[start_task])
    
    # Process death data
    load_death_task = load_data_from_ingestion.submit(wait_for=[death_table_task])
    cleanse_death_task = cleanse_death_data.submit(wait_for=[load_death_task])
    emptiness_check_task = death_emptiness_check.submit(wait_for=[cleanse_death_task])
    
    # Conditional branch for death data
    store_deaths_task = store_deaths_in_postgres.submit(wait_for=[emptiness_check_task])
    clean_death_files_task = clean_tmp_death_files.submit(wait_for=[store_deaths_task])
    
    # Process power plants
    plant_sql_task = create_plant_persist_sql_query.submit(wait_for=[power_plants_table_task])
    store_plants_task = store_plants_in_postgres.submit(wait_for=[plant_sql_task])
    
    # End staging
    staging_end.submit(wait_for=[clean_death_files_task, store_plants_task])


@task(retries=1, retry_delay_seconds=10)
def staging_start():
    """Start the staging stage."""
    return "staging_started"


@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data():
    """Clean and transform nuclear plant data."""
    input_file = Path("dags/data/ingestion/nuclear.csv")
    output_dir = Path("dags/data/staging")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / "nuclear_clean_datas.csv"
    
    # Read and clean data
    df = pd.read_csv(input_file)
    # Add cleaning logic here as needed
    df.to_csv(output_file, index=False)
    
    return str(output_file)


@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data():
    """Clean and transform thermal plant data."""
    input_file = Path("dags/data/ingestion/thermal_plants_.csv")
    output_dir = Path("dags/data/staging")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / "thermal_plants_clean.csv"
    
    # Read and clean data
    df = pd.read_csv(input_file)
    # Add cleaning logic here as needed
    df.to_csv(output_file, index=False)
    
    return str(output_file)


@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table."""
    sql_dir = Path("dags/sql")
    sql_dir.mkdir(parents=True, exist_ok=True)
    sql_file = sql_dir / "create_power_plant_table.sql"
    
    create_sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity DECIMAL(10,2),
        location VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    with open(sql_file, 'w') as f:
        f.write(create_sql)
    
    # Execute SQL
    conn = psycopg2.connect("dbname=postgres user=postgres")
    cursor = conn.cursor()
    cursor.execute(create_sql)
    conn.commit()
    cursor.close()
    conn.close()
    
    return "power_plants_table_created"


@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    sql_dir = Path("dags/sql")
    sql_dir.mkdir(parents=True, exist_ok=True)
    sql_file = sql_dir / "create_death_table.sql"
    
    create_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        first_name VARCHAR(100),
        last_name VARCHAR(100),
        birth_date DATE,
        death_date DATE,
        city VARCHAR(100),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    with open(sql_file, 'w') as f:
        f.write(create_sql)
    
    # Execute SQL
    conn = psycopg2.connect("dbname=postgres user=postgres")
    cursor = conn.cursor()
    cursor.execute(create_sql)
    conn.commit()
    cursor.close()
    conn.close()
    
    return "death_table_created"


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion():
    """Load death-data files and track imports in Redis."""
    r = redis.Redis(host='localhost', port=6379, db=0)
    
    # Find all death files
    death_files = list(Path("dags/data/ingestion").glob("death_*.txt"))
    
    imported_files = []
    for file_path in death_files:
        with open(file_path, 'r', encoding='utf-8') as f:
            content = f.read()
            # Store in Redis
            r.lpush("death_raw", content)
            imported_files.append(str(file_path))
    
    # Track imported files
    r.set("imported_death_files", json.dumps(imported_files))
    
    return {"death_raw_key": "death_raw", "imported_files_key": "imported_death_files"}


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data():
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis(host='localhost', port=6379, db=0)
    
    # Get city geo data
    city_geo_path = Path("dags/data/ingestion/city_geo_loc.csv")
    city_df = pd.read_csv(city_geo_path)
    
    # Get death data from Redis
    death_data = []
    while True:
        item = r.rpop("death_raw")
        if not item:
            break
        death_data.append(item.decode('utf-8'))
    
    # Process and generate SQL
    sql_dir = Path("dags/sql/tmp")
    sql_dir.mkdir(parents=True, exist_ok=True)
    sql_file = sql_dir / "death_insert.sql"
    
    insert_statements = []
    for record in death_data:
        # Parse and cleanse the record (simplified)
        parts = record.strip().split(',')
        if len(parts) >= 4:
            first_name = parts[0].strip()
            last_name = parts[1].strip()
            birth_date = parts[2].strip()
            death_date = parts[3].strip()
            city = parts[4].strip() if len(parts) > 4 else "Unknown"
            
            sql = f"INSERT INTO deaths (first_name, last_name, birth_date, death_date, city) VALUES ('{first_name}', '{last_name}', '{birth_date}', '{death_date}', '{city}');"
            insert_statements.append(sql)
    
    with open(sql_file, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    return str(sql_file)


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_file_path: str):
    """Decide whether death-data persistence should proceed."""
    with open(sql_file_path, 'r') as f:
        content = f.read()
    
    # Check if there are any insert statements
    has_data = "INSERT INTO deaths" in content and len(content.strip()) > 0
    
    return {"proceed": has_data, "sql_file": sql_file_path}


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(check_result: Dict[str, Any]):
    """Insert death data into PostgreSQL."""
    if not check_result.get("proceed", False):
        return "no_data_to_insert"
    
    sql_file = check_result["sql_file"]
    
    with open(sql_file, 'r') as f:
        sql_content = f.read()
    
    conn = psycopg2.connect("dbname=postgres user=postgres")
    cursor = conn.cursor()
    
    # Execute all insert statements
    statements = sql_content.split(';')
    for statement in statements:
        if statement.strip():
            cursor.execute(statement + ';')
    
    conn.commit()
    cursor.close()
    conn.close()
    
    return "deaths_inserted"


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    r = redis.Redis(host='localhost', port=6379, db=0)
    
    # Clear Redis keys
    r.delete("death_raw")
    r.delete("imported_death_files")
    
    # Remove temporary SQL file
    sql_file = Path("dags/sql/tmp/death_insert.sql")
    if sql_file.exists():
        sql_file.unlink()
    
    return "temp_files_cleaned"


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query():
    """Generate SQL insertion statements for plant data."""
    nuclear_file = Path("dags/data/staging/nuclear_clean_datas.csv")
    thermal_file = Path("dags/data/staging/thermal_plants_clean.csv")
    
    # Read both files
    nuclear_df = pd.read_csv(nuclear_file)
    thermal_df = pd.read_csv(thermal_file)
    
    # Combine data
    nuclear_df['type'] = 'nuclear'
    thermal_df['type'] = 'thermal'
    combined_df = pd.concat([nuclear_df, thermal_df], ignore_index=True)
    
    # Generate SQL
    sql_dir = Path("dags/sql/tmp")
    sql_dir.mkdir(parents=True, exist_ok=True)
    sql_file = sql_dir / "plant_insert.sql"
    
    insert_statements = []
    for _, row in combined_df.iterrows():
        name = row.get('name', 'Unknown')
        plant_type = row.get('type', 'Unknown')
        capacity = row.get('capacity', 0)
        location = row.get('location', 'Unknown')
        
        sql = f"INSERT INTO power_plants (name, type, capacity, location) VALUES ('{name}', '{plant_type}', {capacity}, '{location}');"
        insert_statements.append(sql)
    
    with open(sql_file, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    return str(sql_file)


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_file_path: str):
    """Insert plant data into PostgreSQL."""
    with open(sql_file_path, 'r') as f:
        sql_content = f.read()
    
    conn = psycopg2.connect("dbname=postgres user=postgres")
    cursor = conn.cursor()
    
    # Execute all insert statements
    statements = sql_content.split(';')
    for statement in statements:
        if statement.strip():
            cursor.execute(statement + ';')
    
    conn.commit()
    cursor.close()
    conn.close()
    
    return "plants_inserted"


@task(retries=1, retry_delay_seconds=10)
def staging_end():
    """End the staging stage."""
    return "staging_completed"


@flow(name="global_dag")
def global_dag():
    """Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading."""
    # Start pipeline
    start = start_global.submit()
    
    # Run ingestion pipeline
    ingestion_result = ingestion_pipeline(wait_for=[start])
    
    # Run staging pipeline
    staging_result = staging_pipeline(wait_for=[ingestion_result])
    
    # End pipeline
    end_global.submit(wait_for=[staging_result])


if __name__ == '__main__':
    global_dag()