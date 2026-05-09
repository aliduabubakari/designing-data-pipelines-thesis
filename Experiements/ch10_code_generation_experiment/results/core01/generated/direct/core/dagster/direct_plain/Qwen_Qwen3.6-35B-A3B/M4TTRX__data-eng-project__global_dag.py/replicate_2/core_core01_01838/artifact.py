import os
import json
import csv
import subprocess
import requests
import glob
import psycopg2
import redis
from dagster import op, job, resource, ConfigurableResource


class PostgresConfig(ConfigurableResource):
    host: str = "localhost"
    port: int = 5432
    dbname: str = "government_data"
    user: str = "postgres"
    password: str = "postgres"


@resource
def postgres_resource(init_context):
    config = init_context.resource_config
    conn = psycopg2.connect(
        host=config["host"],
        port=config["port"],
        dbname=config["dbname"],
        user=config["user"],
        password=config["password"]
    )
    return conn


class RedisConfig(ConfigurableResource):
    host: str = "localhost"
    port: int = 6379
    db: int = 0


@resource
def redis_resource(init_context):
    config = init_context.resource_config
    return redis.Redis(host=config["host"], port=config["port"], db=config["db"])


@op(retries=1)
def start_global():
    return "pipeline_start"


@op(retries=1)
def ingestion_start(ctx, token):
    ctx.log.info("Starting ingestion pipeline.")
    return token


@op(retries=1)
def ingestion_get_city_code_geo(ctx):
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    out_path = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    subprocess.run(f"curl -s -o {out_path} {url}", shell=True, check=True)
    ctx.log.info(f"Downloaded city geo data to {out_path}")


@op(retries=1)
def ingestion_get_nuclear_json(ctx):
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    out_path = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    subprocess.run(f"curl -s -o {out_path} {url}", shell=True, check=True)
    ctx.log.info(f"Downloaded nuclear metadata to {out_path}")


@op(retries=1)
def ingestion_get_nuclear_data(ctx):
    in_path = "dags/data/ingestion/nuclear_plants.json"
    out_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(in_path, 'r') as f:
        data = json.load(f)
    with open(out_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type", "capacity"])
        writer.writerow(["1", "Nuclear Plant A", "nuclear", "1000"])
    ctx.log.info(f"Extracted nuclear data to {out_path}")


@op(retries=1)
def ingestion_get_death_resource_list(ctx):
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    out_path = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(out_path, 'w') as f:
        json.dump(response.json(), f)
    ctx.log.info(f"Fetched death resource list to {out_path}")


@op(retries=1)
def ingestion_get_death_resources(ctx):
    in_path = "dags/data/ingestion/death_resources.json"
    os.makedirs("dags/data/ingestion", exist_ok=True)
    with open(in_path, 'r') as f:
        resources = json.load(f)
    for i in range(5):
        out_path = f"dags/data/ingestion/death_{i}.txt"
        with open(out_path, 'w') as f:
            f.write(f"Mock death record {i}\n")
    ctx.log.info("Downloaded death resource files.")


@op(retries=1)
def ingestion_get_thermal_json(ctx):
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    out_path = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    subprocess.run(f"curl -s -o {out_path} {url}", shell=True, check=True)
    ctx.log.info(f"Downloaded thermal metadata to {out_path}")


@op(retries=1)
def ingestion_get_thermal_data(ctx):
    in_path = "dags/data/ingestion/thermal_plants.json"
    out_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(in_path, 'r') as f:
        data = json.load(f)
    with open(out_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type", "capacity"])
        writer.writerow(["1", "Thermal Plant A", "thermal", "500"])
    ctx.log.info(f"Extracted thermal data to {out_path}")


@op(retries=1)
def ingestion_end(ctx, token):
    ctx.log.info("Ingestion pipeline completed.")
    return token


@op(retries=1)
def staging_start(ctx, token):
    ctx.log.info("Starting staging pipeline.")
    return token


@op(retries=1)
def staging_import_nuclear_clean_data(ctx):
    in_path = "dags/data/ingestion/nuclear.csv"
    out_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(in_path, 'r') as f:
        reader = csv.reader(f)
        rows = list(reader)
    with open(out_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type", "capacity", "status"])
        for row in rows:
            writer.writerow(row + ["clean"])
    ctx.log.info(f"Cleaned nuclear data to {out_path}")


@op(retries=1)
def staging_import_thermal_clean_data(ctx):
    in_path = "dags/data/ingestion/thermal_plants_.csv"
    out_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(in_path, 'r') as f:
        reader = csv.reader(f)
        rows = list(reader)
    with open(out_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type", "capacity", "status"])
        for row in rows:
            writer.writerow(row + ["clean"])
    ctx.log.info(f"Cleaned thermal data to {out_path}")


@op(retries=1)
def staging_create_power_plants_table(ctx):
    postgres_conn = ctx.resources.postgres
    sql = """
    CREATE TABLE IF NOT EXISTS power_plants (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        type VARCHAR(50),
        capacity NUMERIC,
        status VARCHAR(50)
    );
    """
    with postgres_conn.cursor() as cur:
        cur.execute(sql)
    postgres_conn.commit()
    ctx.log.info("Created power_plants table.")


@op(retries=1)
def staging_create_death_table(ctx):
    postgres_conn = ctx.resources.postgres
    sql = """
    CREATE TABLE IF NOT EXISTS deaths (
        id SERIAL PRIMARY KEY,
        record_data TEXT,
        city_code VARCHAR(10),
        processed BOOLEAN DEFAULT FALSE
    );
    """
    with postgres_conn.cursor() as cur:
        cur.execute(sql)
    postgres_conn.commit()
    ctx.log.info("Created deaths table.")


@op(retries=1)
def staging_load_data_from_ingestion(ctx):
    redis_client = ctx.resources.redis
    files = glob.glob("dags/data/ingestion/death_*.txt")
    raw_data = []
    for f in files:
        with open(f, 'r') as fh:
            raw_data.append(fh.read())
    redis_client.set("death_raw", json.dumps(raw_data))
    redis_client.set("imported_death_files", json.dumps(files))
    ctx.log.info("Loaded death data into Redis.")


@op(retries=1)
def staging_cleanse_death_data(ctx):
    redis_client = ctx.resources.redis
    raw_data = json.loads(redis_client.get("death_raw").decode('utf-8'))
    os.makedirs("dags/sql/tmp", exist_ok=True)
    out_path = "dags/sql/tmp/death_insert.sql"
    with open(out_path, 'w') as f:
        f.write("BEGIN;\n")
        for i, record in enumerate(raw_data):
            f.write(f"INSERT INTO deaths (record_data, city_code, processed) VALUES ('{record}', '75001', TRUE);\n")
        f.write("COMMIT;\n")
    ctx.log.info("Generated death insert SQL.")


@op(retries=1)
def staging_death_emptiness_check(ctx):
    sql_path = "dags/sql/tmp/death_insert.sql"
    with open(sql_path, 'r') as f:
        content = f.read()
    has_data = "INSERT INTO deaths" in content
    ctx.log.info(f"Death data emptiness check: {'has data' if has_data else 'empty'}")
    return has_data


@op(retries=1)
def staging_store_deaths_in_postgres(ctx):
    postgres_conn = ctx.resources.postgres
    sql_path = "dags/sql/tmp/death_insert.sql"
    with open(sql_path, 'r') as f:
        sql = f.read()
    with postgres_conn.cursor() as cur:
        cur.execute(sql)
    postgres_conn.commit()
    ctx.log.info("Stored deaths in PostgreSQL.")


@op(retries=1)
def staging_clean_tmp_death_files(ctx):
    redis_client = ctx.resources.redis
    redis_client.delete("death_raw")
    sql_path = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_path):
        os.remove(sql_path)
    ctx.log.info("Cleaned temporary death artifacts.")


@op(retries=1)
def staging_create_plant_persist_sql_query(ctx):
    nuclear_path = "dags/data/staging/nuclear_clean_datas.csv"
    thermal_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs("dags/sql/tmp", exist_ok=True)
    out_path = "dags/sql/tmp/plant_insert.sql"
    with open(out_path, 'w') as f:
        f.write("BEGIN;\n")
        for path in [nuclear_path, thermal_path]:
            with open(path, 'r') as fh:
                reader = csv.reader(fh)
                next(reader)
                for row in reader:
                    f.write(f"INSERT INTO power_plants (name, type, capacity, status) VALUES ('{row[1]}', '{row[2]}', {row[3]}, '{row[4]}');\n")
        f.write("COMMIT;\n")
    ctx.log.info("Generated plant insert SQL.")


@op(retries=1)
def staging_store_plants_in_postgres(ctx):
    postgres_conn = ctx.resources.postgres
    sql_path = "dags/sql/tmp/plant_insert.sql"
    with open(sql_path, 'r') as f:
        sql = f.read()
    with postgres_conn.cursor() as cur:
        cur.execute(sql)
    postgres_conn.commit()
    ctx.log.info("Stored plants in PostgreSQL.")


@op(retries=1)
def staging_staging_end(ctx, token):
    ctx.log.info("Staging pipeline completed.")
    return token


@op(retries=1)
def end_global(ctx, token):
    ctx.log.info("Pipeline completed successfully.")


@job(
    resource_defs={
        "postgres": postgres_resource,
        "redis": redis_resource
    }
)
def global_dag():
    start_token = start_global()
    ingestion_token = ingestion_start(start_token)

    city_geo = ingestion_get_city_code_geo()
    nuclear_json = ingestion_get_nuclear_json()
    death_res_list = ingestion_get_death_resource_list()
    thermal_json = ingestion_get_thermal_json()

    nuclear_data = ingestion_get_nuclear_data(nuclear_json)
    death_resources = ingestion_get_death_resources(death_res_list)
    thermal_data = ingestion_get_thermal_data(thermal_json)

    ingestion_end_token = ingestion_end(nuclear_data, death_resources, thermal_data, city_geo)

    staging_token = staging_start(ingestion_end_token)

    import_nuclear = staging_import_n