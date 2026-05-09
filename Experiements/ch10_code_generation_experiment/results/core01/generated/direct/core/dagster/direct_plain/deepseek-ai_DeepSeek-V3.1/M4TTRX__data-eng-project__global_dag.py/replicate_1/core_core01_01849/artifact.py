from dagster import op, job, graph, In, Out, Nothing
import requests
import subprocess
import json
import os
import pandas as pd
import redis
import psycopg2

# Minimal resource/config stubs
POSTGRES_CONNECTION_STRING = "postgresql://user:password@localhost:5432/postgres"
REDIS_CONNECTION = redis.Redis(host='localhost', port=6379, db=0)

# Top-level job structure
@op
def start_global():
    return "start_token"

@op
def end_global(_):
    pass

# Ingestion pipeline as a graph
@graph
def ingestion_pipeline():
    get_city_code_geo()
    get_nuclear_json()
    get_death_resource_list()
    get_thermal_json()
    get_nuclear_data()
    get_death_resources()
    get_thermal_data()

@op
def get_city_code_geo():
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    output_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)

@op
def get_nuclear_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    output_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)

@op
def get_nuclear_data():
    input_path = "dags/data/ingestion/nuclear_plants.json"
    output_path = "dags/data/ingestion/nuclear.csv"
    with open(input_path) as f:
        data = json.load(f)
    csv_url = data["resources"][0]["url"]  # Assuming first resource is CSV
    subprocess.run(["curl", "-o", output_path, csv_url], check=True)

@op
def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)

@op
def get_death_resources():
    input_path = "dags/data/ingestion/death_resources.json"
    with open(input_path) as f:
        data = json.load(f)
    resources = data["resources"][:5]  # max_resource=5
    os.makedirs("dags/data/ingestion/", exist_ok=True)
    for resource in resources:
        url = resource["url"]
        filename = f"dags/data/ingestion/death_{resource['id']}.txt"
        subprocess.run(["curl", "-o", filename, url], check=True)

@op
def get_thermal_json():
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    output_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    subprocess.run(["curl", "-o", output_path, url], check=True)

@op
def get_thermal_data():
    input_path = "dags/data/ingestion/thermal_plants.json"
    output_path = "dags/data/ingestion/thermal_plants_.csv"
    with open(input_path) as f:
        data = json.load(f)
    csv_url = data["resources"][0]["url"]  # Assuming first resource is CSV
    subprocess.run(["curl", "-o", output_path, csv_url], check=True)

# Staging pipeline as a graph
@graph
def staging_pipeline():
    import_nuclear_clean_data()
    import_thermal_clean_data()
    create_power_plants_table()
    create_death_table()
    load_data_from_ingestion()
    cleanse_death_data()
    death_emptiness_check()
    store_deaths_in_postgres()
    clean_tmp_death_files()
    create_plant_persist_sql_query()
    store_plants_in_postgres()

@op
def import_nuclear_clean_data():
    input_path = "dags/data/ingestion/nuclear.csv"
    output_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df = pd.read_csv(input_path)
    # Add cleaning logic here
    df.to_csv(output_path, index=False)

@op
def import_thermal_clean_data():
    input_path = "dags/data/ingestion/thermal_plants_.csv"
    output_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df = pd.read_csv(input_path)
    # Add cleaning logic here
    df.to_csv(output_path, index=False)

@op
def create_power_plants_table():
    with open("dags/sql/create_power_plant_table.sql") as f:
        sql = f.read()
    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.close()

@op
def create_death_table():
    with open("dags/sql/create_death_table.sql") as f:
        sql = f.read()
    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.close()

@op
def load_data_from_ingestion():
    death_files = [f for f in os.listdir("dags/data/ingestion/") if f.startswith("death_") and f.endswith(".txt")]
    for file in death_files:
        with open(f"dags/data/ingestion/{file}") as f:
            content = f.read()
        REDIS_CONNECTION.set("death_raw", content)  # Simplified; in reality, might need to append
    REDIS_CONNECTION.set("imported_death_files", json.dumps(death_files))

@op
def cleanse_death_data():
    death_data = REDIS_CONNECTION.get("death_raw")
    geo_data = pd.read_csv("dags/data/ingestion/city_geo_loc.csv")
    # Add cleansing logic here
    sql_inserts = "INSERT INTO deaths VALUES (...);"  # Generated SQL
    os.makedirs("dags/sql/tmp/", exist_ok=True)
    with open("dags/sql/tmp/death_insert.sql", "w") as f:
        f.write(sql_inserts)

@op(out={"proceed": Out(), "skip": Out()})
def death_emptiness_check():
    with open("dags/sql/tmp/death_insert.sql") as f:
        sql = f.read()
    if sql.strip():  # Simple check for non-empty SQL
        yield "proceed"
    else:
        yield "skip"

@op(ins={"decision": In()})
def store_deaths_in_postgres(decision):
    if decision == "proceed":
        with open("dags/sql/tmp/death_insert.sql") as f:
            sql = f.read()
        conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.close()

@op(ins={"decision": In()})
def clean_tmp_death_files(decision):
    if decision == "proceed":
        REDIS_CONNECTION.delete("death_raw")
        os.remove("dags/sql/tmp/death_insert.sql")

@op
def create_plant_persist_sql_query():
    nuclear_data = pd.read_csv("dags/data/staging/nuclear_clean_datas.csv")
    thermal_data = pd.read_csv("dags/data/staging/thermal_plants_clean.csv")
    combined_data = pd.concat([nuclear_data, thermal_data])
    # Generate SQL inserts
    sql_inserts = "INSERT INTO power_plants VALUES (...);"  # Generated SQL
    os.makedirs("dags/sql/tmp/", exist_ok=True)
    with open("dags/sql/tmp/plant_insert.sql", "w") as f:
        f.write(sql_inserts)

@op
def store_plants_in_postgres():
    with open("dags/sql/tmp/plant_insert.sql") as f:
        sql = f.read()
    conn = psycopg2.connect(POSTGRES_CONNECTION_STRING)
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.close()

# Main job definition
@job
def global_dag():
    start_token = start_global()
    ingestion_output = ingestion_pipeline()
    staging_output = staging_pipeline()
    end_global(staging_output)

if __name__ == "__main__":
    global_dag.execute_in_process()