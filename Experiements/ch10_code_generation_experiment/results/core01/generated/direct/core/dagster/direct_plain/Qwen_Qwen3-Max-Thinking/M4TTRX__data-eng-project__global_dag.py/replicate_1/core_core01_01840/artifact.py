import os
import json
import requests
import subprocess
from typing import List, Optional

from dagster import (
    op,
    job,
    In,
    Out,
    Nothing,
    get_dagster_logger,
    resource,
    Field,
    StringSource,
)


# --- Resource Stubs ---
@resource(
    config_schema={
        "host": Field(StringSource, default_value="localhost"),
        "port": Field(int, default_value=5432),
        "user": Field(StringSource, default_value="postgres"),
        "password": Field(StringSource, default_value="postgres"),
        "database": Field(StringSource, default_value="postgres"),
    }
)
def postgres_resource(context):
    return context.resource_config


@resource(
    config_schema={
        "host": Field(StringSource, default_value="redis"),
        "port": Field(int, default_value=6379),
    }
)
def redis_resource(context):
    return context.resource_config


# --- Helper Functions (to simulate callable logic) ---
def download_file(url: str, output_path: str):
    response = requests.get(url)
    response.raise_for_status()
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "wb") as f:
        f.write(response.content)


def extract_csv_from_json(json_path: str, output_path: str, resource_key: str = "resources"):
    with open(json_path, "r") as f:
        data = json.load(f)
    # Assume first resource with format 'csv'
    csv_url = None
    for res in data.get(resource_key, []):
        if res.get("format", "").lower() == "csv":
            csv_url = res["url"]
            break
    if not csv_url:
        raise ValueError(f"No CSV resource found in {json_path}")
    download_file(csv_url, output_path)


def clean_nuclear_data(input_path: str, output_path: str):
    # Placeholder: just copy for now
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_path, "rb") as src, open(output_path, "wb") as dst:
        dst.write(src.read())


def clean_thermal_data(input_path: str, output_path: str):
    # Placeholder: just copy for now
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_path, "rb") as src, open(output_path, "wb") as dst:
        dst.write(src.read())


def load_death_files(death_glob: str, redis_host: str, redis_port: int):
    # Simulate loading into Redis (we'll skip actual Redis interaction)
    get_dagster_logger().info(f"Loading death files from {death_glob} into Redis ({redis_host}:{redis_port})")


def cleanse_death_data(city_geo_path: str, redis_host: str, redis_port: int, sql_output_path: str):
    # Simulate generating SQL
    os.makedirs(os.path.dirname(sql_output_path), exist_ok=True)
    with open(sql_output_path, "w") as f:
        f.write("-- Mock death insert SQL\n")


def check_death_sql_emptiness(sql_path: str) -> bool:
    with open(sql_path, "r") as f:
        content = f.read().strip()
    return len(content) > 0


def clean_tmp_death_files(redis_host: str, redis_port: int, sql_path: str):
    # Simulate cleanup
    if os.path.exists(sql_path):
        os.remove(sql_path)
    get_dagster_logger().info("Cleaned temporary death files")


def create_plant_sql(nuclear_path: str, thermal_path: str, sql_output_path: str):
    # Simulate generating plant SQL
    os.makedirs(os.path.dirname(sql_output_path), exist_ok=True)
    with open(sql_output_path, "w") as f:
        f.write("-- Mock plant insert SQL\n")


# --- Ops for Ingestion Pipeline ---
@op
def start_global() -> Nothing:
    get_dagster_logger().info("Starting global pipeline")


@op
def ingestion_pipeline_start() -> Nothing:
    get_dagster_logger().info("Starting ingestion pipeline")


@op
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    download_file(url, output_path)


@op
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    download_file(url, output_path)


@op
def get_nuclear_data():
    json_path = "dags/data/ingestion/nuclear_plants.json"
    output_path = "dags/data/ingestion/nuclear.csv"
    extract_csv_from_json(json_path, output_path)


@op
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    download_file(url, output_path)


@op
def get_death_resources():
    json_path = "dags/data/ingestion/death_resources.json"
    with open(json_path, "r") as f:
        data = json.load(f)
    resources = data.get("resources", [])[:5]  # max_resource=5
    output_dir = "dags/data/ingestion/"
    os.makedirs(output_dir, exist_ok=True)
    for i, res in enumerate(resources):
        if res.get("format", "").lower() == "txt":
            download_file(res["url"], os.path.join(output_dir, f"death_{i}.txt"))


@op
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    download_file(url, output_path)


@op
def get_thermal_data():
    json_path = "dags/data/ingestion/thermal_plants.json"
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    extract_csv_from_json(json_path, output_path)


@op
def ingestion_pipeline_end() -> Nothing:
    get_dagster_logger().info("Ending ingestion pipeline")


# --- Ops for Staging Pipeline ---
@op
def staging_pipeline_start() -> Nothing:
    get_dagster_logger().info("Starting staging pipeline")


@op
def import_nuclear_clean_data():
    input_path = "dags/data/ingestion/nuclear.csv"
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    clean_nuclear_data(input_path, output_path)


@op
def import_thermal_clean_data():
    input_path = "dags/data/ingestion/thermal_plants_.csv"
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    clean_thermal_data(input_path, output_path)


@op(required_resource_keys={"postgres_resource"})
def create_power_plants_table(context):
    # In real use, would execute SQL from file
    get_dagster_logger().info("Creating power_plants table")


@op(required_resource_keys={"postgres_resource"})
def create_death_table(context):
    # In real use, would execute SQL from file
    get_dagster_logger().info("Creating deaths table")


@op(required_resource_keys={"redis_resource"})
def load_data_from_ingestion(context):
    death_glob = "dags/data/ingestion/death_*.txt"
    redis_config = context.resources.redis_resource
    load_death_files(death_glob, redis_config["host"], redis_config["port"])


@op(required_resource_keys={"redis_resource"})
def cleanse_death_data_op(context):
    city_geo_path = "dags/data/ingestion/city_geo_loc.csv"
    redis_config = context.resources.redis_resource
    sql_output_path = "dags/sql/tmp/death_insert.sql"
    cleanse_death_data(city_geo_path, redis_config["host"], redis_config["port"], sql_output_path)


@op(out={"proceed": Out(bool, is_required=False), "skip": Out(bool, is_required=False)})
def death_emptiness_check():
    sql_path = "dags/sql/tmp/death_insert.sql"
    if not os.path.exists(sql_path):
        return {"skip": True}
    if check_death_sql_emptiness(sql_path):
        return {"proceed": True}
    else:
        return {"skip": True}


@op(required_resource_keys={"postgres_resource"})
def store_deaths_in_postgres(context):
    # In real use, would execute SQL file
    get_dagster_logger().info("Storing deaths in PostgreSQL")


@op(required_resource_keys={"redis_resource"})
def clean_tmp_death_files_op(context):
    redis_config = context.resources.redis_resource
    sql_path = "dags/sql/tmp/death_insert.sql"
    clean_tmp_death_files(redis_config["host"], redis_config["port"], sql_path)


@op
def create_plant_persist_sql_query():
    nuclear_path = "dags/data/staging/nuclear_clean_datas.csv"
    thermal_path = "dags/data/staging/thermal_plants_clean.csv"
    sql_output_path = "dags/sql/tmp/plant_insert.sql"
    create_plant_sql(nuclear_path, thermal_path, sql_output_path)


@op(required_resource_keys={"postgres_resource"})
def store_plants_in_postgres(context):
    # In real use, would execute SQL file
    get_dagster_logger().info("Storing plants in PostgreSQL")


@op
def staging_pipeline_end() -> Nothing:
    get_dagster_logger().info("Ending staging pipeline")


@op
def end_global() -> Nothing:
    get_dagster_logger().info("Ending global pipeline")


# --- Job Definition ---
@job(
    resource_defs={
        "postgres_resource": postgres_resource,
        "redis_resource": redis_resource,
    }
)
def global_dag():
    # Top-level flow
    start = start_global()
    ingestion_done = ingestion_pipeline(start)
    staging_done = staging_pipeline(ingestion_done)
    end_global(staging_done)


def ingestion_pipeline(start: Nothing) -> Nothing:
    _ = ingestion_pipeline_start()
    city_geo = get_city_code_geo()
    nuclear_json = get_nuclear_json()
    death_list = get_death_resource_list()
    thermal_json = get_thermal_json()

    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_list)
    thermal_data = get_thermal_data(thermal_json)

    # All ingestion tasks must complete before end
    ingestion_pipeline_end(
        city_geo,
        nuclear_data,
        death_resources,
        thermal_data,
    )


def staging_pipeline(ingestion_done: Nothing) -> Nothing:
    _ = staging_pipeline_start()
    nuclear_clean = import_nuclear_clean_data()
    thermal_clean = import_thermal_clean_data(nuclear_clean)
    create_power_plants_table(thermal_clean)
    create_death_table()

    load_data_from_ingestion(create_death_table)
    cleanse_death_data_op(load_data_from_ingestion)
    check_result = death_emptiness_check(cleanse_death_data_op)

    # Conditional branch for death persistence
    store_deaths = store_deaths_in_postgres(check_result["proceed"])
    clean_tmp = clean_tmp_death_files_op(store_deaths)

    create_plant_sql = create_plant_persist_sql_query(create_power_plants_table)
    store_plants = store_plants_in_postgres(create_plant_sql)

    # Both branches must complete before staging end
    staging_pipeline_end(clean_tmp, store_plants, check_result["skip"])


if __name__ == "__main__":
    global_dag.execute_in_process()