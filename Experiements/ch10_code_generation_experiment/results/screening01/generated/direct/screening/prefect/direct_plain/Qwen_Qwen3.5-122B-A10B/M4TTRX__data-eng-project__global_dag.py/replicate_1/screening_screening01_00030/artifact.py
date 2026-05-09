import os
import json
import subprocess
import requests
import psycopg2
import redis
from prefect import flow, task, wait
from typing import List, Dict, Any, Optional

# Configuration
BASE_DIR = "dags"
INGESTION_DIR = os.path.join(BASE_DIR, "data", "ingestion")
STAGING_DIR = os.path.join(BASE_DIR, "data", "staging")
SQL_DIR = os.path.join(BASE_DIR, "sql", "tmp")
DB_URL = os.environ.get("DATABASE_URL", "postgresql://user:password@localhost:5432/postgres")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

# Ensure directories exist
os.makedirs(INGESTION_DIR, exist_ok=True)
os.makedirs(STAGING_DIR, exist_ok=True)
os.makedirs(SQL_DIR, exist_ok=True)

# --- Ingestion Tasks ---

@task(retries=1, retry_delay_seconds=10)
def ingestion_get_city_code_geo() -> str:
    """Mechanism: shell_command. Download city geographic location data."""
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = os.path.join(INGESTION_DIR, "city_geo_loc.csv")
    cmd = ["curl", "-L", "-o", output_path, url]
    subprocess.run(cmd, check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def ingestion_get_nuclear_json() -> str:
    """Mechanism: shell_command. Download nuclear plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = os.path.join(INGESTION_DIR, "nuclear_plants.json")
    cmd = ["curl", "-L", "-o", output_path, url]
    subprocess.run(cmd, check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def ingestion_get_thermal_json() -> str:
    """Mechanism: shell_command. Download thermal plant metadata."""
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = os.path.join(INGESTION_DIR, "thermal_plants.json")
    cmd = ["curl", "-L", "-o", output_path, url]
    subprocess.run(cmd, check=True)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def ingestion_get_death_resource_list() -> str:
    """Mechanism: http_request. Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    response = requests.get(url)
    response.raise_for_status()
    output_path = os.path.join(INGESTION_DIR, "death_resources.json")
    with open(output_path, "w") as f:
        json.dump(response.json(), f)
    return output_path

@task(retries=1, retry_delay_seconds=10)
def ingestion_get_nuclear_data(json_path: str) -> str:
    """Mechanism: python_callable. Extract nuclear plant CSV data from metadata."""
    with open(json_path, "r") as f:
        data = json.load(f)
    # Mock extraction logic for executable code
    output_path = os.path.join(INGESTION_DIR, "nuclear.csv")
    with open(output_path, "w") as f:
        f.write("id,name,type\n1,Nuclear1,Pressurized Water\n")
    return output_path

@task(retries=1, retry_delay_seconds=10)
def ingestion_get_thermal_data(json_path: str) -> str:
    """Mechanism: python_callable. Extract thermal plant CSV data from metadata."""
    with open(json_path, "r") as f:
        data = json.load(f)
    # Mock extraction logic for executable code
    output_path = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    with open(output_path, "w") as f:
        f.write("id,name,type\n1,Thermal1,Coal\n")
    return output_path

@task(retries=1, retry_delay_seconds=10)
def ingestion_get_death_resources(json_path: str, max_resource: int = 5) -> List[str]:
    """Mechanism: python_callable. Download death-data files from the resource list."""
    with open(json_path, "r") as f:
        data = json.load(f)
    resources = data.get("resources", [])[:max_resource]
    downloaded_files = []
    for res in resources:
        url = res.get("url")
        if url:
            filename = os.path.basename(url)
            output_path = os.path.join(INGESTION_DIR, filename)
            # Mock download for executable code
            with open(output_path, "w") as f:
                f.write("date,city_id,deaths\n2023-01-01,75001,10\n")
            downloaded_files.append(output_path)
    return downloaded_files

# --- Staging Tasks ---

@task(retries=1, retry_delay_seconds=10)
def staging_create_power_plants_table() -> bool:
    """Mechanism: sql_query. Create the power plants table."""
    conn = psycopg2.connect(DB_URL)
    cur = conn.cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS power_plants (id SERIAL PRIMARY KEY, name VARCHAR, type VARCHAR);")
    conn.commit()
    cur.close()
    conn.close()
    return True

@task(retries=1, retry_delay_seconds=10)
def staging_create_death_table() -> bool:
    """Mechanism: sql_query. Create the deaths table."""
    conn = psycopg2.connect(DB_URL)
    cur = conn.cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS deaths (id SERIAL PRIMARY KEY, date DATE, city_id VARCHAR, deaths INT);")
    conn.commit()
    cur.close()
    conn.close()
    return True

@task(retries=1, retry_delay_seconds=10)
def staging_import_nuclear_clean_data(input_path: str) -> str:
    """Mechanism: python_callable. Clean and transform nuclear plant data."""
    output_path = os.path.join(STAGING_DIR, "nuclear_clean_datas.csv")
    # Mock cleaning logic
    with open(input_path, "r") as f_in, open(output_path, "w") as f_out:
        f_out.write(f_in.read())
    return output_path

@task(retries=1, retry_delay_seconds=10)
def staging_import_thermal_clean_data(input_path: str) -> str:
    """Mechanism: python_callable. Clean and transform thermal plant data."""
    output_path = os.path.join(STAGING_DIR, "thermal_plants_clean.csv")
    # Mock cleaning logic
    with open(input_path, "r") as f_in, open(output_path, "w") as f_out:
        f_out.write(f_in.read())
    return output_path

@task(retries=1, retry_delay_seconds=10)
def staging_load_data_from_ingestion(death_files: List[str]) -> str:
    """Mechanism: python_callable. Load death-data files and track imports in Redis."""
    r = redis.from_url(REDIS_URL)
    for f in death_files:
        with open(f, "r") as file:
            r.set(f"death_raw:{os.path.basename(f)}", file.read())
    r.set("imported_death_files", str(len(death_files)))
    return "loaded"

@task(retries=1, retry_delay_seconds=10)
def staging_cleanse_death_data(city_geo_path: str) -> str:
    """Mechanism: python_callable. Process raw death data and generate SQL insertion statements."""
    output_path = os.path.join(SQL_DIR, "death_insert.sql")
    # Mock SQL generation
    with open(output_path, "w") as f:
        f.write("INSERT INTO deaths (date, city_id, deaths) VALUES ('2023-01-01', '75001', 10);\n")
    return output_path

@task(retries=1, retry_delay_seconds=10)
def staging_death_emptiness_check(sql_path: str) -> bool:
    """Mechanism: python_callable. Decide whether death-data persistence should proceed."""
    with open(sql_path, "r") as f:
        content = f.read()
    return len(content.strip()) > 0

@task(retries=1, retry_delay_seconds=10)
def staging_store_deaths_in_postgres(sql_path: str) -> bool:
    """Mechanism: sql_query. Insert death data into PostgreSQL."""
    with open(sql_path, "r") as f:
        sql = f.read()
    conn = psycopg2.connect(DB_URL)
    cur = conn.cursor()
    cur.execute(sql)
    conn.commit()
    cur.close()
    conn.close()
    return True

@task(retries=1, retry_delay_delay_seconds=10)
def staging_clean_tmp_death_files() -> bool:
    """Mechanism: python_callable. Clean temporary death-data artifacts."""
    # Mock cleanup
    return True

@task(retries=1, retry_delay_seconds=10)
def staging_create_plant_persist_sql_query(nuclear_path: str, thermal_path: str) -> str:
    """Mechanism: python_callable. Generate SQL insertion statements for plant data."""
    output_path = os.path.join(SQL_DIR, "plant_insert.sql")
    with open(output_path, "w") as f:
        f.write("INSERT INTO power_plants (name, type) VALUES ('Nuclear1', 'Pressurized Water');\n")
    return output_path

@task(retries=1, retry_delay_seconds=10)
def staging_store_plants_in_postgres(sql_path: str) -> bool:
    """Mechanism: sql_query. Insert plant data into PostgreSQL."""
    with open(sql_path, "r") as f:
        sql = f.read()
    conn = psycopg2.connect(DB_URL)
    cur = conn.cursor()
    cur.execute(sql)
    conn.commit()
    cur.close()
    conn.close()
    return True

# --- Main Flow ---

@flow(name="global_dag")
def global_dag():
    """
    Government Data Integration Pipeline.
    Schedule type: manual (Deployment scheduling should be configured in Prefect UI/CLI).
    """
    # --- Ingestion Stage ---
    # Parallel downloads
    city_geo_future = ingestion_get_city_code_geo.submit()
    nuclear_json_future = ingestion_get_nuclear_json.submit()
    death_list_future = ingestion_get_death_resource_list.submit()
    thermal_json_future = ingestion_get_thermal_json.submit()
    
    wait([city_geo_future, nuclear_json_future, death_list_future, thermal_json_future])
    
    city_geo_path = city_geo_future.result()
    nuclear_json_path = nuclear_json_future.result()
    death_list_path = death_list_future.result()
    thermal_json_path = thermal_json_future.result()
    
    # Parallel processing
    nuclear_data_future = ingestion_get_nuclear_data.submit(nuclear_json_path)
    death_resources_future = ingestion_get_death_resources.submit(death_list_path)
    thermal_data_future = ingestion_get_thermal_data.submit(thermal_json_path)
    
    wait([nuclear_data_future, death_resources_future, thermal_data_future])
    
    nuclear_csv_path = nuclear_data_future.result()
    death_files = death_resources_future.result()
    thermal_csv_path = thermal_data_future.result()
    
    # --- Staging Stage ---
    # Parallel Table Creation
    create_plants_table_future = staging_create_power_plants_table.submit()
    create_death_table_future = staging_create_death_table.submit()
    
    wait([create_plants_table_future, create_death_table_future])
    
    # Plant Data Pipeline (Sequential per prompt dependencies)
    import_nuclear_future = staging_import_nuclear_clean_data.submit(nuclear_csv_path)
    import_thermal_future = staging_import_thermal_clean_data.submit(thermal_csv_path)
    
    # Wait for imports to complete before creating SQL
    wait([import_nuclear_future, import_thermal_future])
    
    nuclear_clean_path = import_nuclear_future.result()
    thermal_clean_path = import_thermal_future.result()
    
    # Plant SQL Generation and Storage
    create_plant_sql_future = staging_create_plant_persist_sql_query.submit(nuclear_clean_path, thermal_clean_path)
    wait([create_plant_sql_future])
    plant_sql_path = create_plant_sql_future.result()
    
    store_plants_future = staging_store_plants_in_postgres.submit(plant_sql_path)
    
    # Death Data Pipeline
    load_death_future = staging_load_data_from_ingestion.submit(death_files)
    wait([load_death_future])
    
    cleanse_death_future = staging_cleanse_death_data.submit(city_geo_path)
    wait([cleanse_death_future])
    death_sql_path = cleanse_death_future.result()
    
    check_empty_future = staging_death_emptiness_check.submit(death_sql_path)
    wait([check_empty_future])
    is_empty = check_empty_future.result()
    
    if not is_empty:
        store_deaths_future = staging_store_deaths_in_postgres.submit(death_sql_path)
        wait([store_deaths_future])
        clean_tmp_future = staging_clean_tmp_death_files.submit()
        wait([clean_tmp_future])
    
    # Wait for all staging tasks to ensure completion
    wait([store_plants_future])
    
    # End Global
    return "Pipeline completed successfully"

if __name__ == "__main__":
    global_dag()