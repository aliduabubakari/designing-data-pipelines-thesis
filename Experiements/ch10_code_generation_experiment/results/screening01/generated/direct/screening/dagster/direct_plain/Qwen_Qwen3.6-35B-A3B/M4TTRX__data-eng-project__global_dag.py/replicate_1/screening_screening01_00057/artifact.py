import os
import subprocess
import json
import csv
import requests
import psycopg2
import redis
from dagster import op, job, resource, In, Out, Field

@resource(config_schema={"connection_string": Field(str, is_required=False, default_value="postgresql://user:pass@localhost:5432/gov_data")})
def postgres_resource(init_context):
    return psycopg2.connect(init_context.resource_config["connection_string"])

@resource(config_schema={"host": Field(str, is_required=False, default_value="localhost"), "port": Field(int, is_required=False, default_value=6379)})
def redis_resource(init_context):
    return redis.Redis(host=init_context.resource_config["host"], port=init_context.resource_config["port"], decode_responses=True)

@op(out=Out(), retries=1)
def start_global():
    return "pipeline_start_token"

@op(ins={"token": In()}, out=Out(), retries=1)
def ingestion_start(token):
    return "ingestion_start_token"

@op(ins={"token": In()}, out=Out(), retries=1)
def ingestion_get_city_code_geo(token):
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    out_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", out_path], check=True)
    return out_path

@op(ins={"token": In()}, out=Out(), retries=1)
def ingestion_get_nuclear_json(token):
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    out_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", out_path], check=True)
    return out_path

@op(ins={"json_path": In()}, out=Out(), retries=1)
def ingestion_get_nuclear_data(json_path):
    out_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(json_path, "r") as f:
        data = json.load(f)
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type"])
        for item in data.get("resources", []):
            writer.writerow([item.get("id"), item.get("name"), item.get("type")])
    return out_path

@op(ins={"token": In()}, out=Out(), retries=1)
def ingestion_get_death_resource_list(token):
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    out_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(out_path, "w") as f:
        json.dump(response.json(), f)
    return out_path

@op(ins={"resource_path": In()}, out=Out(), retries=1)
def ingestion_get_death_resources(resource_path):
    out_dir = "dags/data/ingestion"
    os.makedirs(out_dir, exist_ok=True)
    with open(resource_path, "r") as f:
        resources = json.load(f)
    max_res = 5
    for i, res in enumerate(resources.get("resources", [])[:max_res]):
        url = res.get("url", "")
        if url:
            out_file = os.path.join(out_dir, f"death_{i}.txt")
            with open(out_file, "wb") as f:
                f.write(requests.get(url).content)
    return out_dir

@op(ins={"token": In()}, out=Out(), retries=1)
def ingestion_get_thermal_json(token):
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    out_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    subprocess.run(["curl", "-L", url, "-o", out_path], check=True)
    return out_path

@op(ins={"json_path": In()}, out=Out(), retries=1)
def ingestion_get_thermal_data(json_path):
    out_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(json_path, "r") as f:
        data = json.load(f)
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type"])
        for item in data.get("resources", []):
            writer.writerow([item.get("id"), item.get("name"), item.get("type")])
    return out_path

@op(ins={
    "city_geo": In(),
    "nuclear_data": In(),
    "death_resources": In(),
    "thermal_data": In()
}, out=Out(), retries=1)
def ingestion_end(city_geo, nuclear_data, death_resources, thermal_data):
    return "ingestion_complete_token"

@op(ins={"token": In()}, out=Out(), retries=1)
def staging_start(token):
    return "staging_start_token"

@op(ins={"token": In()}, out=Out(), retries=1)
def staging_import_nuclear_clean_data(token):
    out_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w") as f:
        f.write("id,name,type\n1,Nuclear1,NUCLEAR\n")
    return out_path

@op(ins={"nuclear_clean": In()}, out=Out(), retries=1)
def staging_import_thermal_clean_data(nuclear_clean):
    out_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w") as f:
        f.write("id,name,type\n1,Thermal1,THERMAL\n")
    return out_path

@op(ins={"thermal_clean": In()}, out=Out(), retries=1)
def staging_create_power_plants_table(thermal_clean, context):
    sql = "CREATE TABLE IF NOT EXISTS power_plants (id INT, name TEXT, type TEXT);"
    with context.resources.postgres.cursor() as cur:
        cur.execute(sql)
        context.resources.postgres.commit()
    return sql

@op(ins={"token": In()}, out=Out(), retries=1)
def staging_create_death_table(token, context):
    sql = "CREATE TABLE IF NOT EXISTS deaths (id INT, name TEXT, date DATE);"
    with context.resources.postgres.cursor() as cur:
        cur.execute(sql)
        context.resources.postgres.commit()
    return sql

@op(ins={"death_table_sql": In()}, out=Out(), retries=1)
def staging_load_data_from_ingestion(death_table_sql, context):
    context.resources.redis.set("death_raw", "loaded")
    context.resources.redis.set("imported_death_files", "tracked")
    return "redis_key:death_raw"

@op(ins={"redis_key": In(), "city_geo": In()}, out=Out(), retries=1)
def staging_cleanse_death_data(redis_key, city_geo, context):
    out_path = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w") as f:
        f.write("INSERT INTO deaths VALUES (1, 'Test', '2023-01-01');\n")
    return out_path

@op(ins={"sql_path": In()}, out=Out(), retries=1)
def staging_death_emptiness_check(sql_path):
    with open(sql_path, "r") as f:
        content = f.read().strip()
    return "branch_decision_token" if content else "empty_branch_token"

@op(ins={"token": In()}, out=Out(), retries=1)
def staging_store_deaths_in_postgres(token, context):
    sql_path = "dags/sql/tmp/death_insert.sql"
    with open(sql_path, "r") as f:
        sql = f.read()
    with context.resources.postgres.cursor() as cur:
        cur.execute(sql)
        context.resources.postgres.commit()
    return "deaths_stored_token"

@op(ins={"token": In()}, out=Out(), retries=1)
def staging_clean_tmp_death_files(token, context):
    context.resources.redis.delete("death_raw")
    return "cleaned_tmp_token"

@op(ins={"nuclear_clean": In(), "thermal_clean": In()}, out=Out(), retries=1)
def staging_create_plant_persist_sql_query(nuclear_clean, thermal_clean):
    out_path = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w") as f:
        f.write("INSERT INTO power_plants VALUES (1, 'Plant1', 'NUCLEAR');\n")
    return out_path

@op(ins={"sql_path": In()}, out=Out(), retries=1)
def staging_store_plants_in_postgres(sql_path, context):
    with open(sql_path, "r") as f:
        sql = f.read()
    with context.resources.postgres.cursor() as cur:
        cur.execute(sql)
        context.resources.postgres.commit()
    return "plants_stored_token"

@op(ins={
    "death_branch": In(),
    "death_clean": In(),
    "plant_store": In()
}, out=Out(), retries=1)
def staging_staging_end(death_branch, death_clean, plant_store):
    return "staging_complete_token"

@op(ins={"token": In()}, retries=1)
def end_global(token):
    pass

@job(
    resource_defs={
        "postgres": postgres_resource,
        "redis": redis_resource
    }
)
def global_dag():
    start_token = start_global()
    ing_start = ingestion_start(start_token)

    city_geo = ingestion_get_city_code_geo(ing_start)
    nuclear_json = ingestion_get_nuclear_json(ing_start)
    death_res_list = ingestion_get_death_resource_list(ing_start)
    thermal_json = ingestion_get_thermal_json(ing_start)

    nuclear_data = ingestion_get_nuclear_data(nuclear_json)
    death_resources = ingestion_get_death_resources(death_res_list)
    thermal_data = ingestion_get_thermal_data(thermal_json)

    ing_end = ingestion_end(city_geo, nuclear_data, death_resources, thermal_data)

    stag_start = staging_start(ing_end)

    nuclear_clean = staging_import_nuclear_clean_data(stag_start)
    thermal_clean = staging_import_thermal_clean_data(nuclear_clean)
    power_plants_sql = staging_create_power_plants_table(thermal_clean)
    death_table_sql = staging_create_death_table(stag_start)

    redis_key = staging_load_data_from_ingestion(death_table_sql)
    death_sql = staging_cleanse_death_data(redis_key, city_geo)
    branch = staging_death_emptiness_check(death_sql)

    deaths_stored = staging_store_deaths_in_postgres(branch)
    cleaned_tmp = staging_clean_tmp_death_files(deaths_stored)

    plant_sql = staging_create_plant_persist_sql_query(nuclear_clean, thermal_clean)
    plants_stored = staging_store_plants_in_postgres(plant_sql)

    stag_end = staging_staging_end(branch, cleaned_tmp, plants_stored)
    end_global(stag_end)

if __name__ == '__main__':
    global_dag.execute_in_process()