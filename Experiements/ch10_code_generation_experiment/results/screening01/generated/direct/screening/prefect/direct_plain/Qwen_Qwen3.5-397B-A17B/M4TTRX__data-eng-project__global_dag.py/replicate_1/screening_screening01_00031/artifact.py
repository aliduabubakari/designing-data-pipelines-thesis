import os
import subprocess
import json
import requests
import redis
import psycopg2
from pathlib import Path
from prefect import flow, task
from prefect.logging import get_run_logger

# Configuration
BASE_DIR = Path("dags")
DATA_DIR = BASE_DIR / "data"
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
SQL_DIR = BASE_DIR / "sql"
TMP_SQL_DIR = SQL_DIR / "tmp"

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "postgres")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

@task(retries=1, retry_delay_seconds=10)
def start_global():
    logger = get_run_logger()
    logger.info("Starting global_dag pipeline")
    return "global_start_token"

@task(retries=1, retry_delay_seconds=10)
def end_global():
    logger = get_run_logger()
    logger.info("Completed global_dag pipeline")
    return "global_end_token"

@task(retries=1, retry_delay_seconds=10)
def ingestion_start():
    logger = get_run_logger()
    logger.info("Starting ingestion_pipeline stage")
    INGESTION_DIR.mkdir(parents=True, exist_ok=True)
    return "ingestion_start_token"

@task(retries=1, retry_delay_seconds=10)
def ingestion_end():
    logger = get_run_logger()
    logger.info("Completed ingestion_pipeline stage")
    return "ingestion_end_token"

@task(retries=1, retry_delay_seconds=10)
def get_city_code_geo():
    logger = get_run_logger()
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = INGESTION_DIR / "city_geo_loc.csv"
    cmd = ["curl", "-L", "-o", str(output_path), url]
    logger.info(f"Downloading city geo data to {output_path}")
    subprocess.run(cmd, check=True)
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_json():
    logger = get_run_logger()
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = INGESTION_DIR / "nuclear_plants.json"
    cmd = ["curl", "-L", "-o", str(output_path), url]
    logger.info(f"Downloading nuclear metadata to {output_path}")
    subprocess.run(cmd, check=True)
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def get_nuclear_data(nuclear_json_path: str):
    logger = get_run_logger()
    output_path = INGESTION_DIR / "nuclear.csv"
    with open(nuclear_json_path, "r") as f:
        data = json.load(f)
    # Mock extraction logic assuming structure contains resources
    logger.info(f"Extracting nuclear CSV from {nuclear_json_path} to {output_path}")
    # Simulate file creation
    with open(output_path, "w") as f:
        f.write("id,name,type\n1,PlantA,Nuclear\n")
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def get_death_resource_list():
    logger = get_run_logger()
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = INGESTION_DIR / "death_resources.json"
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, "w") as f:
        json.dump(response.json(), f)
    logger.info(f"Fetched death resource list to {output_path}")
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def get_death_resources(death_resources_path: str, max_resource: int = 5):
    logger = get_run_logger()
    with open(death_resources_path, "r") as f:
        data = json.load(f)
    # Mock downloading resources
    output_files = []
    resources = data.get("resources", [])[:max_resource]
    for i, res in enumerate(resources):
        file_path = INGESTION_DIR / f"death_{i}.txt"
        with open(file_path, "w") as f:
            f.write(f"Mock death data for {res.get('id', i)}\n")
        output_files.append(str(file_path))
    logger.info(f"Downloaded {len(output_files)} death resource files")
    return output_files

@task(retries=1, retry_delay_seconds=10)
def get_thermal_json():
    logger = get_run_logger()
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = INGESTION_DIR / "thermal_plants.json"
    cmd = ["curl", "-L", "-o", str(output_path), url]
    logger.info(f"Downloading thermal metadata to {output_path}")
    subprocess.run(cmd, check=True)
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def get_thermal_data(thermal_json_path: str):
    logger = get_run_logger()
    output_path = INGESTION_DIR / "thermal_plants_.csv"
    with open(thermal_json_path, "r") as f:
        data = json.load(f)
    logger.info(f"Extracting thermal CSV from {thermal_json_path} to {output_path}")
    with open(output_path, "w") as f:
        f.write("id,name,type\n1,PlantB,Thermal\n")
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def staging_start():
    logger = get_run_logger()
    logger.info("Starting staging_pipeline stage")
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    TMP_SQL_DIR.mkdir(parents=True, exist_ok=True)
    return "staging_start_token"

@task(retries=1, retry_delay_seconds=10)
def staging_end():
    logger = get_run_logger()
    logger.info("Completed staging_pipeline stage")
    return "staging_end_token"

@task(retries=1, retry_delay_seconds=10)
def import_nuclear_clean_data(nuclear_csv_path: str):
    logger = get_run_logger()
    output_path = STAGING_DIR / "nuclear_clean_datas.csv"
    logger.info(f"Cleaning nuclear data from {nuclear_csv_path} to {output_path}")
    # Mock cleaning
    with open(nuclear_csv_path, "r") as src, open(output_path, "w") as dst:
        dst.write(src.read())
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def import_thermal_clean_data(thermal_csv_path: str):
    logger = get_run_logger()
    output_path = STAGING_DIR / "thermal_plants_clean.csv"
    logger.info(f"Cleaning thermal data from {thermal_csv_path} to {output_path}")
    # Mock cleaning
    with open(thermal_csv_path, "r") as src, open(output_path, "w") as dst:
        dst.write(src.read())
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def create_power_plants_table():
    logger = get_run_logger()
    sql_path = SQL_DIR / "create_power_plant_table.sql"
    logger.info(f"Creating power_plants table using {sql_path}")
    # Mock SQL execution
    try:
        conn = psycopg2.connect(host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        cur = conn.cursor()
        if sql_path.exists():
            with open(sql_path, "r") as f:
                cur.execute(f.read())
        else:
            cur.execute("CREATE TABLE IF NOT EXISTS power_plants (id INT, name TEXT, type TEXT);")
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"DB connection failed (mock): {e}")
    return "table:power_plants"

@task(retries=1, retry_delay_seconds=10)
def create_death_table():
    logger = get_run_logger()
    sql_path = SQL_DIR / "create_death_table.sql"
    logger.info(f"Creating deaths table using {sql_path}")
    try:
        conn = psycopg2.connect(host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        cur = conn.cursor()
        if sql_path.exists():
            with open(sql_path, "r") as f:
                cur.execute(f.read())
        else:
            cur.execute("CREATE TABLE IF NOT EXISTS deaths (id INT, details TEXT);")
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"DB connection failed (mock): {e}")
    return "table:deaths"

@task(retries=1, retry_delay_seconds=10)
def load_data_from_ingestion(death_files: list):
    logger = get_run_logger()
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)
    imported_count = 0
    try:
        for f_path in death_files:
            with open(f_path, "r") as f:
                content = f.read()
            r.set("death_raw", content)
            imported_count += 1
        r.set("imported_death_files", json.dumps(death_files))
        logger.info(f"Loaded {imported_count} death files into Redis")
    except Exception as e:
        logger.warning(f"Redis connection failed (mock): {e}")
    return ["redis_key:death_raw", "redis_key:imported_death_files"]

@task(retries=1, retry_delay_seconds=10)
def cleanse_death_data(redis_keys: list, city_geo_path: str):
    logger = get_run_logger()
    output_path = TMP_SQL_DIR / "death_insert.sql"
    logger.info(f"Cleaning death data using {city_geo_path} and generating {output_path}")
    # Mock processing
    with open(output_path, "w") as f:
        f.write("INSERT INTO deaths (id, details) VALUES (1, 'Cleaned Data');\n")
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def death_emptiness_check(sql_path: str):
    logger = get_run_logger()
    logger.info(f"Checking emptiness of {sql_path}")
    try:
        with open(sql_path, "r") as f:
            content = f.read()
        if len(content.strip()) > 0:
            logger.info("Data check passed: SQL file is not empty")
            return True
        else:
            logger.warning("Data check failed: SQL file is empty")
            return False
    except Exception as e:
        logger.error(f"Check failed: {e}")
        return False

@task(retries=1, retry_delay_seconds=10)
def store_deaths_in_postgres(sql_path: str, check_passed: bool):
    logger = get_run_logger()
    if not check_passed:
        logger.warning("Skipping death data storage due to emptiness check failure")
        return "skipped"
    logger.info(f"Storing death data from {sql_path} to PostgreSQL")
    try:
        conn = psycopg2.connect(host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        cur = conn.cursor()
        with open(sql_path, "r") as f:
            cur.execute(f.read())
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"DB connection failed (mock): {e}")
    return "table:deaths"

@task(retries=1, retry_delay_seconds=10)
def clean_tmp_death_files(redis_keys: list, sql_path: str):
    logger = get_run_logger()
    logger.info(f"Cleaning temporary death files and Redis keys")
    try:
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)
        r.delete("death_raw", "imported_death_files")
    except Exception as e:
        logger.warning(f"Redis cleanup failed (mock): {e}")
    try:
        if os.path.exists(sql_path):
            os.remove(sql_path)
    except Exception as e:
        logger.warning(f"File cleanup failed: {e}")
    return "cleaned"

@task(retries=1, retry_delay_seconds=10)
def create_plant_persist_sql_query(thermal_clean_path: str, nuclear_clean_path: str):
    logger = get_run_logger()
    output_path = TMP_SQL_DIR / "plant_insert.sql"
    logger.info(f"Generating plant SQL from {thermal_clean_path} and {nuclear_clean_path}")
    with open(output_path, "w") as f:
        f.write("INSERT INTO power_plants (id, name, type) VALUES (1, 'PlantA', 'Nuclear');\n")
    return str(output_path)

@task(retries=1, retry_delay_seconds=10)
def store_plants_in_postgres(sql_path: str):
    logger = get_run_logger()
    logger.info(f"Storing plant data from {sql_path} to PostgreSQL")
    try:
        conn = psycopg2.connect(host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        cur = conn.cursor()
        with open(sql_path, "r") as f:
            cur.execute(f.read())
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"DB connection failed (mock): {e}")
    return "table:power_plants"

@flow(name="ingestion_pipeline_flow")
def ingestion_pipeline_flow():
    start_future = ingestion_start.submit()
    
    city_geo_future = get_city_code_geo.submit(wait_for=[start_future])
    nuclear_json_future = get_nuclear_json.submit(wait_for=[start_future])
    death_resources_list_future = get_death_resource_list.submit(wait_for=[start_future])
    thermal_json_future = get_thermal_json.submit(wait_for=[start_future])
    
    nuclear_data_future = get_nuclear_data.submit(nuclear_json_future, wait_for=[nuclear_json_future])
    death_resources_future = get_death_resources.submit(death_resources_list_future, wait_for=[death_resources_list_future])
    thermal_data_future = get_thermal_data.submit(thermal_json_future, wait_for=[thermal_json_future])
    
    end_future = ingestion_end.submit(wait_for=[city_geo_future, nuclear_data_future, death_resources_future, thermal_data_future])
    
    return {
        "city_geo": city_geo_future,
        "nuclear_data": nuclear_data_future,
        "death_resources": death_resources_future,
        "thermal_data": thermal_data_future,
        "end": end_future
    }

@flow(name="staging_pipeline_flow")
def staging_pipeline_flow(ingestion_results: dict):
    start_future = staging_start.submit()
    
    nuclear_clean_future = import_nuclear_clean_data.submit(ingestion_results["nuclear_data"], wait_for=[start_future])
    thermal_clean_future = import_thermal_clean_data.submit(ingestion_results["thermal_data"], wait_for=[nuclear_clean_future])
    power_plants_table_future = create_power_plants_table.submit(wait_for=[thermal_clean_future])
    death_table_future = create_death_table.submit(wait_for=[start_future])
    
    plant_sql_future = create_plant_persist_sql_query.submit(
        thermal_clean_future, 
        nuclear_clean_future, 
        wait_for=[power_plants_table_future]
    )
    store_plants_future = store_plants_in_postgres.submit(plant_sql_future, wait_for=[plant_sql_future])
    
    load_death_future = load_data_from_ingestion.submit(ingestion_results["death_resources"], wait_for=[death_table_future])
    cleanse_death_future = cleanse_death_data.submit(load_death_future, ingestion_results["city_geo"], wait_for=[load_death_future])
    death_check_future = death_emptiness_check.submit(cleanse_death_future, wait_for=[cleanse_death_future])
    
    store_deaths_future = store_deaths_in_postgres.submit(cleanse_death_future, death_check_future, wait_for=[death_check_future])
    clean_tmp_future = clean_tmp_death_files.submit(load_death_future, cleanse_death_future, wait_for=[store_deaths_future])
    
    end_future = staging_end.submit(wait_for=[store_plants_future, clean_tmp_future])
    
    return end_future

@flow(name="global_dag")
def global_dag():
    start_token = start_global()
    
    ingestion_results = ingestion_pipeline_flow()
    
    staging_pipeline_flow(ingestion_results)
    
    end_global()

if __name__ == "__main__":
    global_dag()