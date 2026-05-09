import os
import json
import requests
import subprocess
import csv
from typing import List, Optional
from dagster import (
    op,
    job,
    get_dagster_logger,
    RetryPolicy,
    In,
    Out,
    Nothing,
)

# Constants
DATA_DIR = "dags/data"
INGESTION_DIR = os.path.join(DATA_DIR, "ingestion")
STAGING_DIR = os.path.join(DATA_DIR, "staging")
SQL_TMP_DIR = "dags/sql/tmp"
SQL_DIR = "dags/sql"

os.makedirs(INGESTION_DIR, exist_ok=True)
os.makedirs(STAGING_DIR, exist_ok=True)
os.makedirs(SQL_TMP_DIR, exist_ok=True)

# Retry policy
RETRY_POLICY = RetryPolicy(max_retries=1, delay=10)


@op
def start_global():
    get_dagster_logger().info("Starting global pipeline")


@op
def end_global():
    get_dagster_logger().info("Ending global pipeline")


# Ingestion pipeline ops
@op
def ingestion_start():
    get_dagster_logger().info("Starting ingestion pipeline")


@op(retry_policy=RETRY_POLICY)
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = os.path.join(INGESTION_DIR, "city_geo_loc.csv")
    subprocess.run(["curl", "-s", "-L", url, "-o", output_path], check=True)


@op(retry_policy=RETRY_POLICY)
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = os.path.join(INGESTION_DIR, "nuclear_plants.json")
    subprocess.run(["curl", "-s", "-L", url, "-o", output_path], check=True)


@op
def get_nuclear_data():
    input_path = os.path.join(INGESTION_DIR, "nuclear_plants.json")
    output_path = os.path.join(INGESTION_DIR, "nuclear.csv")
    with open(input_path, "r") as f:
        data = json.load(f)
    # Assume first resource is the CSV
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format") == "csv":
            csv_url = resource["url"]
            break
    if csv_url:
        subprocess.run(["curl", "-s", "-L", csv_url, "-o", output_path], check=True)


@op
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = os.path.join(INGESTION_DIR, "death_resources.json")
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, "w") as f:
        json.dump(response.json(), f)


@op
def get_death_resources():
    input_path = os.path.join(INGESTION_DIR, "death_resources.json")
    with open(input_path, "r") as f:
        data = json.load(f)
    resources = data.get("resources", [])
    max_resource = 5
    count = 0
    for resource in resources:
        if count >= max_resource:
            break
        if resource.get("format") == "txt":
            url = resource["url"]
            filename = f"death_{count}.txt"
            output_path = os.path.join(INGESTION_DIR, filename)
            response = requests.get(url)
            if response.status_code == 200:
                with open(output_path, "wb") as f:
                    f.write(response.content)
                count += 1


@op(retry_policy=RETRY_POLICY)
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = os.path.join(INGESTION_DIR, "thermal_plants.json")
    subprocess.run(["curl", "-s", "-L", url, "-o", output_path], check=True)


@op
def get_thermal_data():
    input_path = os.path.join(INGESTION_DIR, "thermal_plants.json")
    output_path = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    with open(input_path, "r") as f:
        data = json.load(f)
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format") == "csv":
            csv_url = resource["url"]
            break
    if csv_url:
        subprocess.run(["curl", "-s", "-L", csv_url, "-o", output_path], check=True)


@op
def ingestion_end():
    get_dagster_logger().info("Ending ingestion pipeline")


# Staging pipeline ops
@op
def staging_start():
    get_dagster_logger().info("Starting staging pipeline")


@op
def import_nuclear_clean_data():
    input_path = os.path.join(INGESTION_DIR, "nuclear.csv")
    output_path = os.path.join(STAGING_DIR, "nuclear_clean_datas.csv")
    # Simple pass-through for demo; in reality, would clean data
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        outfile.write(infile.read())


@op
def import_thermal_clean_data():
    input_path = os.path.join(INGESTION_DIR, "thermal_plants_.csv")
    output_path = os.path.join(STAGING_DIR, "thermal_plants_clean.csv")
    with open(input_path, "r") as infile, open(output_path, "w") as outfile:
        outfile.write(infile.read())


@op
def create_power_plants_table():
    # In real use, would execute SQL from file against DB
    # Here we simulate by ensuring table creation SQL exists
    table_sql_path = os.path.join(SQL_DIR, "create_power_plant_table.sql")
    os.makedirs(SQL_DIR, exist_ok=True)
    if not os.path.exists(table_sql_path):
        with open(table_sql_path, "w") as f:
            f.write(
                "CREATE TABLE IF NOT EXISTS power_plants (id SERIAL PRIMARY KEY, name TEXT);"
            )


@op
def create_death_table():
    table_sql_path = os.path.join(SQL_DIR, "create_death_table.sql")
    os.makedirs(SQL_DIR, exist_ok=True)
    if not os.path.exists(table_sql_path):
        with open(table_sql_path, "w") as f:
            f.write(
                "CREATE TABLE IF NOT EXISTS deaths (id SERIAL PRIMARY KEY, name TEXT);"
            )


@op
def load_data_from_ingestion():
    # Simulate loading death files into Redis (here we just note it)
    get_dagster_logger().info("Loading death data into Redis (simulated)")


@op
def cleanse_death_data():
    city_geo_path = os.path.join(INGESTION_DIR, "city_geo_loc.csv")
    output_sql_path = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    # Simulate generating SQL
    with open(output_sql_path, "w") as f:
        f.write("INSERT INTO deaths (name) VALUES ('John Doe');")


@op
def death_emptiness_check() -> bool:
    sql_path = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return True
    return False


@op
def store_deaths_in_postgres():
    sql_path = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    # Simulate executing SQL
    get_dagster_logger().info(f"Executing {sql_path} against PostgreSQL (simulated)")


@op
def clean_tmp_death_files():
    sql_path = os.path.join(SQL_TMP_DIR, "death_insert.sql")
    if os.path.exists(sql_path):
        os.remove(sql_path)
    get_dagster_logger().info("Cleaned temporary death files")


@op
def create_plant_persist_sql_query():
    nuclear_path = os.path.join(STAGING_DIR, "nuclear_clean_datas.csv")
    thermal_path = os.path.join(STAGING_DIR, "thermal_plants_clean.csv")
    output_sql_path = os.path.join(SQL_TMP_DIR, "plant_insert.sql")
    # Simulate generating plant insert SQL
    with open(output_sql_path, "w") as f:
        f.write("INSERT INTO power_plants (name) VALUES ('Plant A');")


@op
def store_plants_in_postgres():
    sql_path = os.path.join(SQL_TMP_DIR, "plant_insert.sql")
    get_dagster_logger().info(f"Executing {sql_path} against PostgreSQL (simulated)")


@op
def staging_end():
    get_dagster_logger().info("Ending staging pipeline")


@job
def global_dag():
    # Top-level flow
    start = start_global()
    ingestion_done = ingestion_pipeline(start)
    staging_done = staging_pipeline(ingestion_done)
    end_global(staging_done)


def ingestion_pipeline(start: Nothing):
    # Ingestion subgraph
    _ = ingestion_start()
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_list = get_death_resource_list()
    thermal_json = get_thermal_json()

    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_list)
    thermal_data = get_thermal_data(thermal_json)

    # All ingestion tasks must complete before end
    ingestion_end(
        city_geo,
        nuclear_data,
        death_resources,
        thermal_data,
    )


def staging_pipeline(ingestion_done: Nothing):
    # Staging subgraph
    _ = staging_start()

    nuclear_clean = import_nuclear_clean_data()
    thermal_clean = import_thermal_clean_data(nuclear_clean)
    power_table = create_power_plants_table(thermal_clean)
    death_table = create_death_table()

    load_data = load_data_from_ingestion(death_table)
    cleanse = cleanse_death_data(load_data)
    check = death_emptiness_check(cleanse)

    # Conditional branch: only store deaths if not empty
    store_deaths = store_deaths_in_postgres(check)
    clean_files = clean_tmp_death_files(store_deaths)

    plant_sql = create_plant_persist_sql_query(power_table)
    store_plants = store_plants_in_postgres(plant_sql)

    # Both branches must complete before staging_end
    staging_end(clean_files, store_plants)


if __name__ == "__main__":
    global_dag.execute_in_process()