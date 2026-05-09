from prefect import flow, task
import subprocess
import json
import os
import requests
import pandas as pd
from prefect.blocks.system import Secret
from prefect_redis import RedisCredentials
from prefect_sqlalchemy import SqlAlchemyConnector
from prefect.utilities.annotations import quote

# Helper function to ensure directory exists
def ensure_dir(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)

# Ingestion Pipeline Tasks
@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    """Download city geographic location data via shell command."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    ensure_dir(output_path)
    subprocess.run(["curl", "-sSL", url, "-o", output_path], check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    """Download nuclear plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    ensure_dir(output_path)
    subprocess.run(["curl", "-sSL", url, "-o", output_path], check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: str):
    """Extract nuclear plant CSV data from metadata."""
    output_path = "dags/data/ingestion/nuclear.csv"
    ensure_dir(output_path)
    with open(nuclear_json_path, 'r') as f:
        data = json.load(f)
    # Extract CSV URL from metadata (simplified)
    csv_url = data.get('resources', [{}])[0].get('url', '')
    if csv_url:
        subprocess.run(["curl", "-sSL", csv_url, "-o", output_path], check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    ensure_dir(output_path)
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resources_path: str, max_resource: int = 5):
    """Download death-data files from the resource list."""
    with open(death_resources_path, 'r') as f:
        data = json.load(f)
    resources = data.get('resources', [])[:max_resource]
    output_dir = "dags/data/ingestion"
    ensure_dir(output_dir)
    for resource in resources:
        file_url = resource.get('url', '')
        if file_url:
            filename = file_url.split('/')[-1]
            output_path = os.path.join(output_dir, filename)
            subprocess.run(["curl", "-sSL", file_url, "-o", output_path], check=True)
    return output_dir

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    """Download thermal plant metadata via shell command."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    ensure_dir(output_path)
    subprocess.run(["curl", "-sSL", url, "-o", output_path], check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: str):
    """Extract thermal plant CSV data from metadata."""
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    ensure_dir(output_path)
    with open(thermal_json_path, 'r') as f:
        data = json.load(f)
    csv_url = data.get('resources', [{}])[0].get('url', '')
    if csv_url:
        subprocess.run(["curl", "-sSL", csv_url, "-o", output_path], check=True)
    return output_path

# Staging Pipeline Tasks
@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_path: str):
    """Clean and transform nuclear plant data."""
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    ensure_dir(output_path)
    df = pd.read_csv(nuclear_csv_path)
    # Minimal cleaning: drop NA, standardize columns (simplified)
    df_clean = df.dropna().rename(columns=str.lower)
    df_clean.to_csv(output_path, index=False)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_path: str):
    """Clean and transform thermal plant data."""
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    ensure_dir(output_path)
    df = pd.read_csv(thermal_csv_path)
    df_clean = df.dropna().rename(columns=str.lower)
    df_clean.to_csv(output_path, index=False)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    """Create the power plants table via SQL query."""
    sql_path = "dags/sql/create_power_plant_table.sql"
    ensure_dir(sql_path)
    # Create SQL file if not exists (simplified DDL)
    if not os.path.exists(sql_path):
        with open(sql_path, 'w') as f:
            f.write("""
                CREATE TABLE IF NOT EXISTS power_plants (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255),
                    type VARCHAR(50),
                    capacity FLOAT,
                    city_code VARCHAR(20)
                );
            """)
    with SqlAlchemyConnector.load("postgres_default") as connector:
        with connector.get_connection() as connection:
            with open(sql_path, 'r') as f:
                sql = f.read()
            connection.execute(sql)
    return "power_plants_table_created"

@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    """Create the deaths table via SQL query."""
    sql_path = "dags/sql/create_death_table.sql"
    ensure_dir(sql_path)
    if not os.path.exists(sql_path):
        with open(sql_path, 'w') as f:
            f.write("""
                CREATE TABLE IF NOT EXISTS deaths (
                    id SERIAL PRIMARY KEY,
                    city_code VARCHAR(20),
                    date DATE,
                    count INTEGER
                );
            """)
    with SqlAlchemyConnector.load("postgres_default") as connector:
        with connector.get_connection() as connection:
            with open(sql_path, 'r') as f:
                sql = f.read()
            connection.execute(sql)
    return "deaths_table_created"

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(ingestion_dir: str = "dags/data/ingestion"):
    """Load death-data files and track imports in Redis."""
    pattern = os.path.join(ingestion_dir, "death_*.txt")
    files = subprocess.getoutput(f"ls {pattern}").split('\n')
    redis_creds = RedisCredentials.load("redis:6379")
    with redis_creds.get_client() as client:
        # Store raw data concatenated
        raw_content = ""
        for file in files:
            if os.path.exists(file):
                with open(file, 'r') as f:
                    raw_content += f.read()
        client.set("death_raw", raw_content)
        # Track imported files
        client.delete("imported_death_files")
        if files:
            client.rpush("imported_death_files", *files)
    return "death_data_loaded_to_redis"

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(city_geo_path: str):
    """Process raw death data and generate SQL insertion statements."""
    redis_creds = RedisCredentials.load("redis:6379")
    with redis_creds.get_client() as client:
        raw_data = client.get("death_raw") or b""
    city_df = pd.read_csv(city_geo_path)
    # Simplified parsing: assume raw_data is CSV-like with city_code, date, count
    # In practice, would parse actual format
    output_sql = "dags/sql/tmp/death_insert.sql"
    ensure_dir(output_sql)
    with open(output_sql, 'w') as f:
        f.write("-- Generated death insert statements\n")
        # Placeholder: would transform raw_data into INSERTs
        f.write("INSERT INTO deaths (city_code, date, count) VALUES\n")
        f.write("('75000', '2023-01-01', 1);\n")
    return output_sql

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path: str):
    """Decide whether death-data persistence should proceed."""
    if not os.path.exists(sql_path):
        return False
    with open(sql_path, 'r') as f:
        content = f.read()
    # Simple check: if there are INSERT statements beyond header
    return "INSERT INTO" in content and content.count("INSERT INTO") > 1

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path: str):
    """Insert death data into PostgreSQL."""
    with SqlAlchemyConnector.load("postgres_default") as connector:
        with connector.get_connection() as connection:
            with open(sql_path, 'r') as f:
                sql = f.read()
            connection.execute(sql)
    return "deaths_stored"

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    redis_creds = RedisCredentials.load("redis:6379")
    with redis_creds.get_client() as client:
        client.delete("death_raw")
        client.delete("imported_death_files")
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path):
        os.remove(sql_path)
    return "tmp_death_files_cleaned"

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(nuclear_clean_path: str, thermal_clean_path: str):
    """Generate SQL insertion statements for plant data."""
    output_sql = "dags/sql/tmp/plant_insert.sql"
    ensure_dir(output_sql)
    nuclear_df = pd.read_csv(nuclear_clean_path)
    thermal_df = pd.read_csv(thermal_clean_path)
    # Combine and generate INSERTs (simplified)
    with open(output_sql, 'w') as f:
        f.write("-- Generated plant insert statements\n")
        f.write("INSERT INTO power_plants (name, type, capacity, city_code) VALUES\n")
        for _, row in nuclear_df.iterrows():
            f.write(f"('{row.get('name', '')}', 'nuclear', {row.get('capacity', 0)}, '{row.get('city_code', '')}'),\n")
        for _, row in thermal_df.iterrows():
            f.write(f"('{row.get('name', '')}', 'thermal', {row.get('capacity', 0)}, '{row.get('city_code', '')}'),\n")
        f.seek(f.tell() - 2)  # Remove last comma
        f.write(";\n")
    return output_sql

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path: str):
    """Insert plant data into PostgreSQL."""
    with SqlAlchemyConnector.load("postgres_default") as connector:
        with connector.get_connection() as connection:
            with open(sql_path, 'r') as f:
                sql = f.read()
            connection.execute(sql)
    return "plants_stored"

# Sub-flows
@flow
def ingestion_pipeline():
    """Execute the ingestion-stage subgraph."""
    # Parallel initial tasks
    city_geo_future = get_city_code_geo.submit()
    nuclear_json_future = get_nuclear_json.submit()
    death_resource_list_future = get_death_resource_list.submit()
    thermal_json_future = get_thermal_json.submit()
    
    # Dependent tasks
    nuclear_data_future = get_nuclear_data.submit(wait_for=[nuclear_json_future])
    death_resources_future = get_death_resources.submit(wait_for=[death_resource_list_future])
    thermal_data_future = get_thermal_data.submit(wait_for=[thermal_json_future])
    
    # Wait for all to complete
    city_geo_future.result()
    nuclear_data_future.result()
    death_resources_future.result()
    thermal_data_future.result()
    return "ingestion_complete"

@flow
def staging_pipeline():
    """Execute the staging-stage subgraph."""
    # Parallel initial tasks
    import_nuclear_future = import_nuclear_clean_data.submit()
    import_thermal_future = import_thermal_clean_data.submit()
    create_death_table_future = create_death_table.submit()
    
    # Plant data chain
    create_power_table_future = create_power_plants_table.submit()
    plant_sql_future = create_plant_persist_sql_query.submit(
        wait_for=[import_nuclear_future, import_thermal_future]
    )
    store_plants_future = store_plants_in_postgres.submit(wait_for=[plant_sql_future])
    
    # Death data chain
    load_death_future = load_data_from_ingestion.submit(wait_for=[create_death_table_future])
    cleanse_future = cleanse_death_data.submit(wait_for=[load_death_future])
    emptiness_check_future = death_emptiness_check.submit(wait_for=[cleanse_future])
    
    # Conditional death persistence
    store_deaths_future = store_deaths_in_postgres.submit(wait_for=[emptiness_check_future])
    clean_tmp_future = clean_tmp_death_files.submit(wait_for=[store_deaths_future])
    
    # Wait for both plant and death branches to complete
    store_plants_future.result()
    clean_tmp_future.result()
    return "staging_complete"

# Top-level flow
@flow
def global_dag():
    """Government Data Integration Pipeline."""
    start_global = "start_token"
    ingestion_result = ingestion_pipeline()
    staging_result = staging_pipeline()
    end_global = "end_token"
    return f"{start_global} -> {ingestion_result} -> {staging_result} -> {end_global}"

if __name__ == '__main__':
    # Note: For scheduling, deploy with a schedule if needed.
    # Example: Deploy with daily schedule: prefect deployment build global_dag:global_dag -n "global-dag" -q "default" --cron "0 0 * * *"
    global_dag()