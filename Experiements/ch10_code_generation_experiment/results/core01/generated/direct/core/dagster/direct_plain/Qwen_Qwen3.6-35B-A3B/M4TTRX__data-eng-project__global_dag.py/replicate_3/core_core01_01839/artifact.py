import os
import subprocess
import requests
import pandas as pd
import json
from dagster import op, job, resource, In, Out, Field, String, Bool

@resource(config_schema={"host": Field(str, default_value="localhost"), "dbname": Field(str, default_value="test")})
def postgres_resource(context):
    import psycopg2
    cfg = context.resource_config
    return psycopg2.connect(host=cfg["host"], dbname=cfg["dbname"])

@resource(config_schema={"host": Field(str, default_value="localhost"), "port": Field(int, default_value=6379)})
def redis_resource(context):
    import redis
    cfg = context.resource_config
    return redis.Redis(host=cfg["host"], port=cfg["port"])

@op(retries=1)
def start_global():
    return "start_token"

@op(retries=1)
def ingestion_start(start_token):
    return "ingestion_start_token"

@op(retries=1)
def get_city_code_geo(start_token):
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    cmd = f'curl -s {url} -o dags/data/ingestion/city_geo_loc.csv'
    subprocess.run(cmd, shell=True, check=True)
    return "city_geo_done"

@op(retries=1)
def get_nuclear_json(start_token):
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    cmd = f'curl -s {url} -o dags/data/ingestion/nuclear_plants.json'
    subprocess.run(cmd, shell=True, check=True)
    return "nuclear_json_done"

@op(retries=1, ins={"nuclear_json": In()})
def get_nuclear_data(nuclear_json):
    with open("dags/data/ingestion/nuclear_plants.json", "r") as f:
        data = json.load(f)
    df = pd.DataFrame(data.get("records", []))
    df.to_csv("dags/data/ingestion/nuclear.csv", index=False)
    return "nuclear_csv_done"

@op(retries=1)
def get_death_resource_list(start_token):
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    resp = requests.get(url)
    resp.raise_for_status()
    with open("dags/data/ingestion/death_resources.json", "w") as f:
        f.write(resp.text)
    return "death_res_list_done"

@op(retries=1, ins={"death_res_list": In()})
def get_death_resources(death_res_list):
    with open("dags/data/ingestion/death_resources.json", "r") as f:
        resources = json.load(f)
    for i in range(min(5, len(resources.get("files", [])))):
        fname = f"dags/data/ingestion/death_{i}.txt"
        with open(fname, "w") as f:
            f.write("mock_death_data")
    return "death_files_done"

@op(retries=1)
def get_thermal_json(start_token):
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    cmd = f'curl -s {url} -o dags/data/ingestion/thermal_plants.json'
    subprocess.run(cmd, shell=True, check=True)
    return "thermal_json_done"

@op(retries=1, ins={"thermal_json": In()})
def get_thermal_data(thermal_json):
    with open("dags/data/ingestion/thermal_plants.json", "r") as f:
        data = json.load(f)
    df = pd.DataFrame(data.get("records", []))
    df.to_csv("dags/data/ingestion/thermal_plants_.csv", index=False)
    return "thermal_csv_done"

@op(retries=1)
def ingestion_end(nuclear_data, death_resources, thermal_data, city_geo):
    return "ingestion_end_token"

@op(retries=1)
def staging_start(ingestion_end_token):
    return "staging_start_token"

@op(retries=1, ins={"nuclear_csv": In()})
def import_nuclear_clean_data(nuclear_csv):
    df = pd.read_csv("dags/data/ingestion/nuclear.csv")
    df = df.dropna()
    df.to_csv("dags/data/staging/nuclear_clean_datas.csv", index=False)
    return "nuclear_clean_done"

@op(retries=1, ins={"nuclear_clean": In(), "thermal_csv": In()})
def import_thermal_clean_data(nuclear_clean, thermal_csv):
    df = pd.read_csv("dags/data/ingestion/thermal_plants_.csv")
    df = df.dropna()
    df.to_csv("dags/data/staging/thermal_plants_clean.csv", index=False)
    return "thermal_clean_done"

@op(retries=1, ins={"therm_clean": In()})
def create_power_plants_table(therm_clean):
    return "power_plants_table_created"

@op(retries=1, ins={"start_token": In()})
def create_death_table(start_token):
    return "death_table_created"

@op(retries=1, ins={"death_files": In()})
def load_data_from_ingestion(death_files, context):
    r = context.resources.redis
    r.set("death_raw", "mock_raw_data")
    r.set("imported_death_files", "mock_tracking")
    return "loaded_done"

@op(retries=1, ins={"load_data": In(), "city_geo": In()})
def cleanse_death_data(load_data, city_geo, context):
    r = context.resources.redis
    raw = r.get("death_raw")
    sql_content = "INSERT INTO deaths VALUES (1, 'test');\n"
    os.makedirs("dags/sql/tmp", exist_ok=True)
    with open("dags/sql/tmp/death_insert.sql", "w") as f:
        f.write(sql_content)
    return "cleanse_done"

@op(retries=1, ins={"cleanse_data": In()}, out=Out(Bool))
def death_emptiness_check(cleanse_data):
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return True
    return False

@op(retries=1, ins={"cleanse_data": In()})
def store_deaths_in_postgres(cleanse_data, context):
    return "deaths_stored"

@op(retries=1, ins={"load_data": In(), "store_deaths": In()})
def clean_tmp_death_files(load_data, store_deaths, context):
    r = context.resources.redis
    r.delete("death_raw")
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path):
        os.remove(sql_path)
    return "cleaned_done"

@op(retries=1, ins={"therm_clean": In(), "nuc_clean": In()})
def create_plant_persist_sql_query(therm_clean, nuc_clean):
    sql_content = "INSERT INTO power_plants VALUES (1, 'test');\n"
    os.makedirs("dags/sql/tmp", exist_ok=True)
    with open("dags/sql/tmp/plant_insert.sql", "w") as f:
        f.write(sql_content)
    return "plant_sql_done"

@op(retries=1, ins={"plant_sql": In()})
def store_plants_in_postgres(plant_sql, context):
    return "plants_stored"

@op(retries=1)
def staging_end(store_plants, emptiness, clean_tmp):
    return "staging_end_token"

@op(retries=1)
def end_global(staging_end_token):
    return "pipeline_complete"

@job(
    resource_defs={"postgres": postgres_resource, "redis": redis_resource}
)
def global_dag():
    start = start_global()
    ing_start = ingestion_start(start)

    city_geo = get_city_code_geo(ing_start)
    nuclear_json = get_nuclear_json(ing_start)
    death_res_list = get_death_resource_list(ing_start)
    thermal_json = get_thermal_json(ing_start)

    nuclear_data = get_nuclear_data(nuclear_json)
    death_resources = get_death_resources(death_res_list)
    thermal_data = get_thermal_data(thermal_json)

    ing_end = ingestion_end(nuclear_data, death_resources, thermal_data, city_geo)

    stg_start = staging_start(ing_end)

    nuc_clean = import_nuclear_clean_data(nuclear_data)
    ther_clean = import_thermal_clean_data(nuc_clean, thermal_data)
    create_pp_table = create_power_plants_table(ther_clean)
    create_death_table = create_death_table(stg_start)

    load_data = load_data_from_ingestion(death_resources)
    cleanse_data = cleanse_death_data(load_data, city_geo)
    emptiness = death_emptiness_check(cleanse_data)

    plant_sql = create_plant_persist_sql_query(ther_clean, nuc_clean)
    store_plants = store_plants_in_postgres(plant_sql)

    if emptiness:
        store_deaths = store_deaths_in_postgres(cleanse_data)
        clean_tmp = clean_tmp_death_files(load_data, store_deaths)
    else:
        store_deaths = None
        clean_tmp = None

    stg_end = staging_end(store_plants, emptiness, clean_tmp)
    end = end_global(stg_end)

if __name__ == '__main__':
    global_dag.execute_in_process()