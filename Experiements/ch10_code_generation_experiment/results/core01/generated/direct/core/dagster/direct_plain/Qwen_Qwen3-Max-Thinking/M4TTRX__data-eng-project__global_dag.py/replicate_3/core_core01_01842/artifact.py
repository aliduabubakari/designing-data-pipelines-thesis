import os
import json
import subprocess
import requests
from pathlib import Path
from typing import List, Optional

from dagster import (
    op,
    job,
    graph,
    get_dagster_logger,
    RetryPolicy,
    In,
    Out,
)

# --- Helper functions and constants ---

DATA_DIR = Path("dags/data")
INGESTION_DIR = DATA_DIR / "ingestion"
STAGING_DIR = DATA_DIR / "staging"
SQL_TMP_DIR = Path("dags/sql/tmp")

INGESTION_DIR.mkdir(parents=True, exist_ok=True)
STAGING_DIR.mkdir(parents=True, exist_ok=True)
SQL_TMP_DIR.mkdir(parents=True, exist_ok=True)

# URLs
CITY_GEO_URL = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
NUCLEAR_DATASET_URL = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
DEATH_DATASET_URL = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
THERMAL_DATASET_URL = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"

# File paths
CITY_GEO_FILE = INGESTION_DIR / "city_geo_loc.csv"
NUCLEAR_JSON_FILE = INGESTION_DIR / "nuclear_plants.json"
NUCLEAR_RAW_CSV = INGESTION_DIR / "nuclear.csv"
THERMAL_JSON_FILE = INGESTION_DIR / "thermal_plants.json"
THERMAL_RAW_CSV = INGESTION_DIR / "thermal_plants_.csv"
DEATH_RESOURCES_FILE = INGESTION_DIR / "death_resources.json"
DEATH_CLEAN_SQL = SQL_TMP_DIR / "death_insert.sql"
PLANT_CLEAN_SQL = SQL_TMP_DIR / "plant_insert.sql"
NUCLEAR_CLEAN_CSV = STAGING_DIR / "nuclear_clean_datas.csv"
THERMAL_CLEAN_CSV = STAGING_DIR / "thermal_plants_clean.csv"

# Retry policy
RETRY_POLICY = RetryPolicy(max_retries=1, delay=10)


# --- Ingestion Pipeline Ops ---

@op
def start_global():
    get_dagster_logger().info("Starting global pipeline")


@op
def end_global():
    get_dagster_logger().info("Ending global pipeline")


@op(retry_policy=RETRY_POLICY)
def get_city_code_geo():
    cmd = ["curl", "-s", CITY_GEO_URL, "-o", str(CITY_GEO_FILE)]
    subprocess.run(cmd, check=True)


@op(retry_policy=RETRY_POLICY)
def get_nuclear_json():
    cmd = ["curl", "-s", NUCLEAR_DATASET_URL, "-o", str(NUCLEAR_JSON_FILE)]
    subprocess.run(cmd, check=True)


@op
def get_nuclear_data():
    with open(NUCLEAR_JSON_FILE) as f:
        data = json.load(f)
    # Assume first resource is the CSV
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource["url"]
            break
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear dataset")
    cmd = ["curl", "-s", csv_url, "-o", str(NUCLEAR_RAW_CSV)]
    subprocess.run(cmd, check=True)


@op
def get_death_resource_list():
    resp = requests.get(DEATH_DATASET_URL)
    resp.raise_for_status()
    with open(DEATH_RESOURCES_FILE, "w") as f:
        json.dump(resp.json(), f)


@op
def get_death_resources():
    with open(DEATH_RESOURCES_FILE) as f:
        data = json.load(f)
    resources = data.get("resources", [])[:5]  # max_resource=5
    for i, resource in enumerate(resources):
        if resource.get("format", "").lower() == "txt":
            url = resource["url"]
            filename = INGESTION_DIR / f"death_{i}.txt"
            cmd = ["curl", "-s", url, "-o", str(filename)]
            subprocess.run(cmd, check=True)


@op(retry_policy=RETRY_POLICY)
def get_thermal_json():
    cmd = ["curl", "-s", THERMAL_DATASET_URL, "-o", str(THERMAL_JSON_FILE)]
    subprocess.run(cmd, check=True)


@op
def get_thermal_data():
    with open(THERMAL_JSON_FILE) as f:
        data = json.load(f)
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource["url"]
            break
    if not csv_url:
        raise ValueError("No CSV resource found in thermal dataset")
    cmd = ["curl", "-s", csv_url, "-o", str(THERMAL_RAW_CSV)]
    subprocess.run(cmd, check=True)


# --- Staging Pipeline Ops ---

@op
def import_nuclear_clean_data():
    # Placeholder: in real code, this would clean/transform nuclear.csv
    # For now, just copy to staging
    NUCLEAR_CLEAN_CSV.write_text(NUCLEAR_RAW_CSV.read_text())


@op
def import_thermal_clean_data():
    # Placeholder: clean/transform thermal_plants_.csv
    THERMAL_CLEAN_CSV.write_text(THERMAL_RAW_CSV.read_text())


@op
def create_power_plants_table():
    # In real code, this would execute SQL from dags/sql/create_power_plant_table.sql
    get_dagster_logger().info("Creating power_plants table (mock)")


@op
def create_death_table():
    # In real code, this would execute SQL from dags/sql/create_death_table.sql
    get_dagster_logger().info("Creating deaths table (mock)")


@op
def load_data_from_ingestion():
    # Simulate loading death_*.txt into Redis (mock)
    get_dagster_logger().info("Loading death data into Redis (mock)")


@op
def cleanse_death_data():
    # Simulate processing death data and generating SQL
    DEATH_CLEAN_SQL.write_text("-- Mock death insert SQL\nINSERT INTO deaths VALUES (1, 'John');")


@op
def death_emptiness_check() -> bool:
    # Check if death_insert.sql is non-empty
    content = DEATH_CLEAN_SQL.read_text().strip()
    return len(content) > 0


@op
def store_deaths_in_postgres():
    # Execute death_insert.sql
    get_dagster_logger().info("Storing deaths in PostgreSQL (mock)")


@op
def clean_tmp_death_files():
    # Clean up Redis and temp files (mock)
    if DEATH_CLEAN_SQL.exists():
        DEATH_CLEAN_SQL.unlink()
    get_dagster_logger().info("Cleaned temporary death files")


@op
def create_plant_persist_sql_query():
    # Generate plant_insert.sql from cleaned CSVs
    plant_data = NUCLEAR_CLEAN_CSV.read_text() + THERMAL_CLEAN_CSV.read_text()
    PLANT_CLEAN_SQL.write_text(f"-- Mock plant insert SQL\n{plant_data[:100]}")


@op
def store_plants_in_postgres():
    # Execute plant_insert.sql
    get_dagster_logger().info("Storing plants in PostgreSQL (mock)")


# --- Graphs for sub-pipelines ---

@graph
def ingestion_pipeline():
    start = start_global()
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    thermal_json = get_thermal_json()
    death_list = get_death_resource_list()

    nuclear_data = get_nuclear_data(nuclear_json)
    thermal_data = get_thermal_data(thermal_json)
    death_resources = get_death_resources(death_list)

    # All ingestion tasks must complete before end
    end = end_global()
    return end


@graph
def staging_pipeline():
    # Start staging
    start = start_global()

    # Power plant flow
    nuclear_clean = import_nuclear_clean_data()
    thermal_clean = import_thermal_clean_data(nuclear_clean)
    create_table = create_power_plants_table(thermal_clean)
    create_plant_sql = create_plant_persist_sql_query(
        thermal_clean, nuclear_clean
    )
    store_plants = store_plants_in_postgres(create_plant_sql)

    # Death flow
    create_death = create_death_table()
    load_death = load_data_from_ingestion(create_death)
    cleanse_death = cleanse_death_data(load_death)
    death_nonempty = death_emptiness_check(cleanse_death)

    # Conditional branch for death persistence
    store_deaths = store_deaths_in_postgres(cleanse_death)
    clean_tmp = clean_tmp_death_files(store_deaths)

    # Final staging end: all paths must converge
    staging_end = end_global()
    return staging_end


# --- Main Job ---

@job
def global_dag():
    ingestion_done = ingestion_pipeline()
    staging_done = staging_pipeline(ingestion_done)
    end_global(staging_done)


if __name__ == "__main__":
    global_dag.execute_in_process()