import os
import json
import subprocess
import requests
from pathlib import Path
from typing import List, Optional

from dagster import (
    op,
    job,
    get_dagster_logger,
    In,
    Out,
    Nothing,
    resource,
    Field,
    StringSource,
)


# --- Resources ---
@resource(
    config_schema={
        "host": Field(StringSource, default_value="localhost"),
        "port": Field(int, default_value=5432),
        "database": Field(StringSource, default_value="postgres"),
        "user": Field(StringSource, default_value="postgres"),
        "password": Field(StringSource, default_value=""),
    }
)
def postgres_resource(context):
    # Placeholder for actual DB connection logic
    return context.resource_config


@resource(
    config_schema={
        "host": Field(StringSource, default_value="redis"),
        "port": Field(int, default_value=6379),
    }
)
def redis_resource(context):
    # Placeholder for Redis connection
    return context.resource_config


# --- Helper functions ---
def ensure_dir_exists(path: str):
    Path(path).parent.mkdir(parents=True, exist_ok=True)


# --- Ingestion Pipeline Ops ---
@op
def start_global() -> Nothing:
    get_dagster_logger().info("Starting global pipeline")


@op
def ingestion_pipeline_start() -> Nothing:
    get_dagster_logger().info("Starting ingestion pipeline")


@op
def get_city_code_geo() -> str:
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    ensure_dir_exists(output_path)
    subprocess.run(["curl", "-s", "-o", output_path, url], check=True)
    return output_path


@op
def get_nuclear_json() -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    ensure_dir_exists(output_path)
    subprocess.run(["curl", "-s", "-o", output_path, url], check=True)
    return output_path


@op
def get_nuclear_data(nuclear_json_path: str) -> str:
    with open(nuclear_json_path, "r") as f:
        data = json.load(f)
    # Assume first resource is the CSV
    csv_url = data["resources"][0]["url"]
    output_path = "dags/data/ingestion/nuclear.csv"
    ensure_dir_exists(output_path)
    subprocess.run(["curl", "-s", "-o", output_path, csv_url], check=True)
    return output_path


@op
def get_death_resource_list() -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    ensure_dir_exists(output_path)
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, "w") as f:
        json.dump(response.json(), f)
    return output_path


@op
def get_death_resources(death_resource_list_path: str) -> List[str]:
    with open(death_resource_list_path, "r") as f:
        data = json.load(f)
    resources = data["resources"][:5]  # max_resource=5
    output_paths = []
    for i, resource in enumerate(resources):
        url = resource["url"]
        output_path = f"dags/data/ingestion/death_{i}.txt"
        ensure_dir_exists(output_path)
        response = requests.get(url)
        response.raise_for_status()
        with open(output_path, "w") as f:
            f.write(response.text)
        output_paths.append(output_path)
    return output_paths


@op
def get_thermal_json() -> str:
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    ensure_dir_exists(output_path)
    subprocess.run(["curl", "-s", "-o", output_path, url], check=True)
    return output_path


@op
def get_thermal_data(thermal_json_path: str) -> str:
    with open(thermal_json_path, "r") as f:
        data = json.load(f)
    # Assume first resource is the CSV
    csv_url = data["resources"][0]["url"]
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    ensure_dir_exists(output_path)
    subprocess.run(["curl", "-s", "-o", output_path, csv_url], check=True)
    return output_path


@op
def ingestion_pipeline_end() -> Nothing:
    get_dagster_logger().info("Ending ingestion pipeline")


# --- Staging Pipeline Ops ---
@op
def staging_pipeline_start() -> Nothing:
    get_dagster_logger().info("Starting staging pipeline")


@op
def import_nuclear_clean_data(nuclear_raw_path: str) -> str:
    # Simple pass-through for demo; in reality, would clean data
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    ensure_dir_exists(output_path)
    with open(nuclear_raw_path, "r") as src, open(output_path, "w") as dst:
        dst.write(src.read())
    return output_path


@op
def import_thermal_clean_data(thermal_raw_path: str) -> str:
    # Simple pass-through for demo
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    ensure_dir_exists(output_path)
    with open(thermal_raw_path, "r") as src, open(output_path, "w") as dst:
        dst.write(src.read())
    return output_path


@op(required_resource_keys={"postgres_resource"})
def create_power_plants_table() -> Nothing:
    # In real implementation, would read SQL file and execute
    get_dagster_logger().info("Creating power_plants table")


@op(required_resource_keys={"postgres_resource"})
def create_death_table() -> Nothing:
    # In real implementation, would read SQL file and execute
    get_dagster_logger().info("Creating deaths table")


@op
def load_data_from_ingestion(death_file_paths: List[str]) -> str:
    # Simulate loading into Redis
    get_dagster_logger().info(f"Loading {len(death_file_paths)} death files")
    return "death_raw_key"


@op
def cleanse_death_data(redis_key: str, city_geo_path: str) -> str:
    # Generate SQL file
    output_path = "dags/sql/tmp/death_insert.sql"
    ensure_dir_exists(output_path)
    with open(output_path, "w") as f:
        f.write("-- Mock death insert SQL\n")
    return output_path


@op
def death_emptiness_check(death_sql_path: str) -> bool:
    # Check if SQL file is non-empty
    is_empty = os.path.getsize(death_sql_path) == 0
    return not is_empty


@op(required_resource_keys={"postgres_resource"})
def store_deaths_in_postgres(death_sql_path: str) -> Nothing:
    # Execute SQL file
    get_dagster_logger().info("Storing deaths in PostgreSQL")


@op
def clean_tmp_death_files(redis_key: str, death_sql_path: str) -> Nothing:
    # Clean up
    if os.path.exists(death_sql_path):
        os.remove(death_sql_path)
    get_dagster_logger().info("Cleaned temporary death files")


@op
def create_plant_persist_sql_query(
    thermal_clean_path: str, nuclear_clean_path: str
) -> str:
    output_path = "dags/sql/tmp/plant_insert.sql"
    ensure_dir_exists(output_path)
    with open(output_path, "w") as f:
        f.write("-- Mock plant insert SQL\n")
    return output_path


@op(required_resource_keys={"postgres_resource"})
def store_plants_in_postgres(plant_sql_path: str) -> Nothing:
    # Execute SQL file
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
    end_global().with_dependencies({"ingestion_pipeline": staging_done})


def ingestion_pipeline(start: Nothing):
    # Ingestion subgraph
    start_ingest = ingestion_pipeline_start().with_dependencies({"start": start})
    city_geo = get_city_code_geo().with_dependencies({"start": start_ingest})
    nuclear_json = get_nuclear_json().with_dependencies({"start": start_ingest})
    death_list = get_death_resource_list().with_dependencies({"start": start_ingest})
    thermal_json = get_thermal_json().with_dependencies({"start": start_ingest})

    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_list)
    thermal_data = get_thermal_data(thermal_json)

    ingestion_pipeline_end().with_dependencies(
        {
            "city_geo": city_geo,
            "nuclear_data": nuclear_data,
            "death_resources": death_resources,
            "thermal_data": thermal_data,
        }
    )
    return Nothing


def staging_pipeline(ingestion_done: Nothing):
    # Staging subgraph
    start_stage = staging_pipeline_start().with_dependencies({"ingestion_done": ingestion_done})

    # Power plant flow
    nuclear_clean = import_nuclear_clean_data(
        get_nuclear_data(get_nuclear_json())
    ).with_dependencies({"start": start_stage})
    thermal_clean = import_thermal_clean_data(
        get_thermal_data(get_thermal_json())
    ).with_dependencies({"nuclear_clean": nuclear_clean})
    create_power_plants_table().with_dependencies({"thermal_clean": thermal_clean})
    plant_sql = create_plant_persist_sql_query(thermal_clean, nuclear_clean)
    store_plants_in_postgres(plant_sql)

    # Death flow
    create_death_table().with_dependencies({"start": start_stage})
    death_files = get_death_resources(get_death_resource_list())
    redis_key = load_data_from_ingestion(death_files)
    death_sql = cleanse_death_data(redis_key, get_city_code_geo())
    has_deaths = death_emptiness_check(death_sql)

    # Conditional branch for deaths
    store_deaths_in_postgres(death_sql).with_dependencies({"has_deaths": has_deaths})
    clean_tmp_death_files(redis_key, death_sql).with_dependencies({"has_deaths": has_deaths})

    staging_pipeline_end()


if __name__ == "__main__":
    global_dag.execute_in_process()