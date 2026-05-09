import json
import os
import subprocess
import time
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
    return None


@task(retries=1, retry_delay_seconds=10)
def ingestion_start():
    """Start the ingestion stage."""
    print("Starting ingestion pipeline")
    return "ingestion_start_token"


@task(retries=1, retry_delay_seconds=10)
def ingestion_end():
    """End the ingestion stage."""
    print("Ingestion pipeline completed")
    return "ingestion_end_token"


@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = Path("dags/data/ingestion/city_geo_loc.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    cmd = f"curl -L -o {output_path} {url}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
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
    
    cmd = f"curl -L -o {output_path} '{url}'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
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
    resources = metadata.get('resources', [])
    
    for i, resource in enumerate(resources[:max_resource]):
        if resource.get('format') == 'txt':
            url = resource.get('url')
            if url:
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
    
    cmd = f"curl -L -o {output_path} '{url}'"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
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
def staging_start():
    """Start the staging stage."""
    print("Starting staging pipeline")
    return "staging_start_token"


@task(retries=1, retry_delay_seconds=10)
def staging_end():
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
    
    create_sql = """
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
        f.write(create_sql)
    
    with SqlAlchemyConnector.load("postgres-default") as database:
        database.execute_sql(create_sql)
    
    print("Created power_plants table")
    return True


@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table."""
    sql_path = Path("dags/sql/create_death_table.sql")
    sql_path.parent.mkdir(parents=True, exist_ok=True)
    
    create_sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        year INTEGER,
        month INTEGER,
        department VARCHAR(10),
        city_code VARCHAR(10),
        city_name VARCHAR(255),
        deaths_count INTEGER,
        latitude DECIMAL(9,6),
        longitude DECIMAL(9,6),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    with open(sql_path, 'w') as f:
        f.write(create_sql)
    
    with SqlAlchemyConnector.load("postgres-default") as database:
        database.execute_sql(create_sql)
    
    print("Created deaths table")
    return True


@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: List[str]):
    """Load death-data files and track imports in Redis."""
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    all_data = []
    imported_files = []
    
    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
            all_data.append(content)
            imported_files.append(file_path)
    
    redis_client.set('death_raw', '\n'.join(all_data))
    redis_client.set('imported_death_files', json.dumps(imported_files))
    
    print(f"Loaded {len(death_files)} death files to Redis")
    return True


@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: str):
    """Process raw death data and generate SQL insertion statements."""
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    raw_data = redis_client.get('death_raw')
    if not raw_data:
        raise ValueError("No death data found in Redis")
    
    city_geo_df = pd.read_csv(city_geo_path)
    city_geo_df = city_geo_df[['code_commune_INSEE', 'latitude', 'longitude', 'nom_commune']]
    city_geo_df.columns = ['city_code', 'latitude', 'longitude', 'city_name']
    
    lines = raw_data.decode('utf-8').split('\n')
    insert_statements = []
    
    for line in lines:
        if line.strip():
            parts = line.strip().split('\t')
            if len(parts) >= 4:
                year, month, city_code, deaths = parts[:4]
                
                geo_info = city_geo_df[city_geo_df['city_code'] == city_code]
                lat = geo_info['latitude'].iloc[0] if not geo_info.empty else None
                lon = geo_info['longitude'].iloc[0] if not geo_info.empty else None
                city_name = geo_info['city_name'].iloc[0] if not geo_info.empty else city_code
                
                department = city_code[:2] if len(city_code) >= 2 else '00'
                
                insert_sql = f"""
                INSERT INTO deaths (year, month, department, city_code, city_name, deaths_count, latitude, longitude)
                VALUES ({year}, {month}, '{department}', '{city_code}', '{city_name.replace("'", "''")}', 
                        {deaths}, {lat if lat else 'NULL'}, {lon if lon else 'NULL'});
                """
                insert_statements.append(insert_sql)
    
    output_path = Path("dags/sql/tmp/death_insert.sql")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    print(f"Generated {len(insert_statements)} death insert statements")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(death_sql_path: str):
    """Decide whether death-data persistence should proceed."""
    with open(death_sql_path, 'r') as f:
        content = f.read()
    
    if not content.strip():
        print("No death data to insert, skipping persistence")
        return False
    
    line_count = len([line for line in content.split('\n') if line.strip()])
    print(f"Found {line_count} death records to insert")
    return line_count > 0


@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(death_sql_path: str):
    """Insert death data into PostgreSQL."""
    with open(death_sql_path, 'r') as f:
        sql_statements = f.read()
    
    if not sql_statements.strip():
        print("No SQL statements to execute")
        return False
    
    with SqlAlchemyConnector.load("postgres-default") as database:
        for statement in sql_statements.split(';'):
            if statement.strip():
                database.execute_sql(statement.strip())
    
    print("Death data inserted into PostgreSQL")
    return True


@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    redis_client.delete('death_raw')
    redis_client.delete('imported_death_files')
    
    death_sql_path = Path("dags/sql/tmp/death_insert.sql")
    if death_sql_path.exists():
        death_sql_path.unlink()
    
    print("Cleaned temporary death files")
    return True


@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_clean_path: str, thermal_clean_path: str):
    """Generate SQL insertion statements for plant data."""
    nuclear_df = pd.read_csv(nuclear_clean_path)
    thermal_df = pd.read_csv(thermal_clean_path)
    
    insert_statements = []
    
    for _, row in nuclear_df.iterrows():
        insert_sql = f"""
        INSERT INTO power_plants (name, type, capacity_mw, location, region, department, 
                                  latitude, longitude, operational_year)
        VALUES ('{str(row.get('name', '')).replace("'", "''")}', 'nuclear', 
                {row.get('capacity_mw', 0)}, '{str(row.get('location', '')).replace("'", "''")}', 
                '{str(row.get('region', '')).replace("'", "''")}', '{str(row.get('department', '')).replace("'", "''")}', 
                {row.get('latitude', 0)}, {row.get('longitude', 0)}, {row.get('operational_year', 0)});
        """
        insert_statements.append(insert_sql)
    
    for _, row in thermal_df.iterrows():
        insert_sql = f"""
        INSERT INTO power_plants (name, type, capacity_mw, location, region, department, 
                                  latitude, longitude, operational_year)
        VALUES ('{str(row.get('name', '')).replace("'", "''")}', 'thermal', 
                {row.get('capacity_mw', 0)}, '{str(row.get('location', '')).replace("'", "''")}', 
                '{str(row.get('region', '')).replace("'", "''")}', '{str(row.get('department', '')).replace("'", "''")}', 
                {row.get('latitude', 0)}, {row.get('longitude', 0)}, {row.get('operational_year', 0)});
        """
        insert_statements.append(insert_sql)
    
    output_path = Path("dags/sql/tmp/plant_insert.sql")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, 'w') as f:
        f.write('\n'.join(insert_statements))
    
    print(f"Generated {len(insert_statements)} plant insert statements")
    return str(output_path)


@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(plant_sql_path: str):
    """Insert plant data into PostgreSQL."""
    with open(plant_sql_path, 'r') as f:
        sql_statements = f.read()
    
    if not sql_statements.strip():
        print("No SQL statements to execute")
        return False
    
    with SqlAlchemyConnector.load("postgres-default") as database:
        for statement in sql_statements.split(';'):
            if statement.strip():
                database.execute_sql(statement.strip())
    
    print("Plant data inserted into PostgreSQL")
    return True


@flow
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    start_token = ingestion_start()
    
    city_task = get_city_code_geo.submit()
    nuclear_json_task = get_nuclear_json.submit()
    death_list_task = get_death_resource_list.submit()
    thermal_json_task = get_thermal_json.submit()
    
    nuclear_data_task = get_nuclear_data.submit(nuclear_json_task)
    death_resources_task = get_death_resources.submit(death_list_task)
    thermal_data_task = get_thermal_data.submit(thermal_json_task)
    
    results = [city_task, nuclear_data_task, death_resources_task, thermal_data_task]
    
    for task_result in results:
        task_result.result()
    
    return ingestion_end()


@flow
def staging_pipeline():
    """Execute the staging-stage subgraph for transformation and persistence."""
    start_token = staging_start()
    
    death_table_task = create_death_table.submit()
    
    nuclear_csv_path = None
    thermal_csv_path = None
    city_geo_path = None
    death_files = None
    
    def collect_ingestion_results():
        nonlocal nuclear_csv_path, thermal_csv_path, city_geo_path, death_files
        
        ingestion_results = ingestion_pipeline()
        
        import os
        if os.path.exists("dags/data/ingestion/nuclear.csv"):
            nuclear_csv_path = "dags/data/ingestion/nuclear.csv"
        if os.path.exists("dags/data/ingestion/thermal_plants_.csv"):
            thermal_csv_path = "dags/data/ingestion/thermal_plants_.csv"
        if os.path.exists("dags/data/ingestion/city_geo_loc.csv"):
            city_geo_path = "dags/data/ingestion/city_geo_loc.csv"
        
        death_files = []
        for i in range(5):
            file_path = f"dags/data/ingestion/death_{i:03d}.txt"
            if os.path.exists(file_path):
                death_files.append(file_path)
    
    collect_ingestion_results()
    
    if not nuclear_csv_path or not thermal_csv_path:
        raise ValueError("Missing ingestion data files")
    
    nuclear_clean_task = import_nuclear_clean_data.submit(nuclear_csv_path)
    thermal_clean_task = import_thermal_clean_data.submit(thermal_csv_path)
    
    nuclear_clean_path = nuclear_clean_task.result()
    thermal_clean_path = thermal_clean_task.result()
    
    plants_table_task = create_power_plants_table.submit()
    
    load_data_task = load_data_from_ingestion.submit(death_files)
    cleanse_task = cleanse_death_data.submit(city_geo_path)
    emptiness_check_task = death_emptiness_check.submit(cleanse_task)
    
    should_persist = emptiness_check_task.result()
    
    if should_persist:
        store_deaths_task = store_deaths_in_postgres.submit(cleanse_task)
        clean_tmp_task = clean_tmp_death_files.submit()
        clean_tmp_task.result()
    else:
        print("Skipping death data persistence")
    
    create_plant_sql_task = create_plant_persist_sql_query.submit(nuclear_clean_path, thermal_clean_path)
    store_plants_task = store_plants_in_postgres.submit(create_plant_sql_task)
    
    store_plants_task.result()
    
    return staging_end()


@flow
def global_dag():
    """Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading."""
    # Schedule type: manual - add deployment scheduling comment here
    # For production deployment, use: prefect deployment build global_dag.py:global_dag -n gov-data-deployment
    
    start_token = start_global()
    
    ingestion_result = ingestion_pipeline()
    
    staging_result = staging_pipeline()
    
    end_global()
    
    return "Pipeline completed successfully"


if __name__ == "__main__":
    global_dag()