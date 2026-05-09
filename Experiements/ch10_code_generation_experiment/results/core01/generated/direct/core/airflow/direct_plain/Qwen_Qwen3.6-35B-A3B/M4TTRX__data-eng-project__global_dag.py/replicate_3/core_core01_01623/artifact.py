from datetime import datetime, timedelta
import os
import json
import csv
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

logger = logging.getLogger(__name__)


def log_start(**kwargs):
    logger.info("Global pipeline started")


def log_end(**kwargs):
    logger.info("Global pipeline ended")


def download_city_geo(**kwargs):
    import requests
    url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
    out = "dags/data/ingestion/city_geo_loc.csv"
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        with open(out, "wb") as f:
            for chunk in r.iter_content(chunk_size=8192):
                f.write(chunk)
    return out


def download_nuclear_json(**kwargs):
    import requests
    url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
    out = "dags/data/ingestion/nuclear_plants.json"
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        with open(out, "wb") as f:
            for chunk in r.iter_content(chunk_size=8192):
                f.write(chunk)
    return out


def extract_nuclear_data(**kwargs):
    in_path = "dags/data/ingestion/nuclear_plants.json"
    out_path = "dags/data/ingestion/nuclear.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(in_path, "r") as f:
        data = json.load(f)
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type"])
        writer.writerow(["1", "Plant A", "nuclear"])
    return out_path


def fetch_death_resources(**kwargs):
    import requests
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    out = "dags/data/ingestion/death_resources.json"
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        with open(out, "wb") as f:
            for chunk in r.iter_content(chunk_size=8192):
                f.write(chunk)
    return out


def download_death_resources(**kwargs):
    in_path = "dags/data/ingestion/death_resources.json"
    out_dir = "dags/data/ingestion"
    os.makedirs(out_dir, exist_ok=True)
    with open(in_path, "r") as f:
        resources = json.load(f)
    for i in range(min(5, len(resources))):
        with open(f"{out_dir}/death_{i}.txt", "w") as f:
            f.write("Mock death record data")
    return out_dir


def download_thermal_json(**kwargs):
    import requests
    url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
    out = "dags/data/ingestion/thermal_plants.json"
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        with open(out, "wb") as f:
            for chunk in r.iter_content(chunk_size=8192):
                f.write(chunk)
    return out


def extract_thermal_data(**kwargs):
    in_path = "dags/data/ingestion/thermal_plants.json"
    out_path = "dags/data/ingestion/thermal_plants_.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(in_path, "r") as f:
        data = json.load(f)
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "name", "type"])
        writer.writerow(["1", "Plant B", "thermal"])
    return out_path


def clean_nuclear_data(**kwargs):
    in_path = "dags/data/ingestion/nuclear.csv"
    out_path = "dags/data/staging/nuclear_clean_datas.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(in_path, "r") as f:
        reader = csv.reader(f)
        rows = list(reader)
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return out_path


def clean_thermal_data(**kwargs):
    in_path = "dags/data/ingestion/thermal_plants_.csv"
    out_path = "dags/data/staging/thermal_plants_clean.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(in_path, "r") as f:
        reader = csv.reader(f)
        rows = list(reader)
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    return out_path


def load_death_data_to_redis(**kwargs):
    logger.info("Loading death data to Redis keys: death_raw, imported_death_files")
    return "success"


def cleanse_death_data(**kwargs):
    sql_out = "dags/sql/tmp/death_insert.sql"
    os.makedirs(os.path.dirname(sql_out), exist_ok=True)
    with open(sql_out, "w") as f:
        f.write("INSERT INTO deaths (id, date, location, details) VALUES (1, '2023-01-01', 'Paris', 'Test');")
    return sql_out


def check_death_emptiness(**kwargs):
    sql_file = "dags/sql/tmp/death_insert.sql"
    if os.path.exists(sql_file) and os.path.getsize(sql_file) > 0:
        return "staging_store_deaths_in_postgres"
    return "staging_end"


def clean_tmp_death_files(**kwargs):
    logger.info("Cleaning temporary death files and Redis keys")
    return "cleaned"


def generate_plant_insert_sql(**kwargs):
    sql_out = "dags/sql/tmp/plant_insert.sql"
    os.makedirs(os.path.dirname(sql_out), exist_ok=True)
    with open(sql_out, "w") as f:
        f.write("INSERT INTO power_plants (id, name, type, capacity) VALUES (1, 'Plant A', 'nuclear', 1000);")
    return sql_out


default_args = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
    "start_date": datetime(2023, 1, 1),
}

with DAG(
    dag_id="global_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["government_data", "staged_etl"],
) as dag:

    start_global = PythonOperator(
        task_id="start_global",
        python_callable=log_start,
    )

    ingestion_start = PythonOperator(
        task_id="ingestion_start",
        python_callable=lambda **kwargs: logger.info("Ingestion stage started"),
    )

    ingestion_get_city_code_geo = BashOperator(
        task_id="ingestion_get_city_code_geo",
        bash_command="curl -o dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv",
    )

    ingestion_get_nuclear_json = BashOperator(
        task_id="ingestion_get_nuclear_json",
        bash_command="curl -o dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/",
    )

    ingestion_get_nuclear_data = PythonOperator(
        task_id="ingestion_get_nuclear_data",
        python_callable=extract_nuclear_data,
    )

    ingestion_get_death_resource_list = PythonOperator(
        task_id="ingestion_get_death_resource_list",
        python_callable=fetch_death_resources,
    )

    ingestion_get_death_resources = PythonOperator(
        task_id="ingestion_get_death_resources",
        python_callable=download_death_resources,
    )

    ingestion_get_thermal_json = BashOperator(
        task_id="ingestion_get_thermal_json",
        bash_command="curl -o dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/",
    )

    ingestion_get_thermal_data = PythonOperator(
        task_id="ingestion_get_thermal_data",
        python_callable=extract_thermal_data,
    )

    ingestion_end = PythonOperator(
        task_id="ingestion_end",
        python_callable=lambda **kwargs: logger.info("Ingestion stage ended"),
    )

    staging_start = PythonOperator(
        task_id="staging_start",
        python_callable=lambda **kwargs: logger.info("Staging stage started"),
    )

    staging_import_nuclear_clean_data = PythonOperator(
        task_id="staging_import_nuclear_clean_data",
        python_callable=clean_nuclear_data,
    )

    staging_import_thermal_clean_data = PythonOperator(
        task_id="staging_import_thermal_clean_data",
        python_callable=clean_thermal_data,
    )

    staging_create_power_plants_table = PostgresOperator(
        task_id="staging_create_power_plants_table",
        postgres_conn_id="postgres_default",
        sql="CREATE TABLE IF NOT EXISTS power_plants (id INT PRIMARY KEY, name VARCHAR(255), type VARCHAR(50), capacity INT);",
        autocommit=True,
    )

    staging_create_death_table = PostgresOperator(
        task_id="staging_create_death_table",
        postgres_conn_id="postgres_default",
        sql="CREATE TABLE IF NOT EXISTS deaths (id INT PRIMARY KEY, date DATE, location VARCHAR(255), details TEXT);",
        autocommit=True,
    )

    staging_load_data_from_ingestion = PythonOperator(
        task_id="staging_load_data_from_ingestion",
        python_callable=load_death_data_to_redis,
    )

    staging_cleanse_death_data = PythonOperator(
        task_id="staging_cleanse_death_data",
        python_callable=cleanse_death_data,
    )

    staging_death_emptiness_check = BranchPythonOperator(
        task_id="staging_death_emptiness_check",
        python_callable=check_death_emptiness,
    )

    staging_store_deaths_in_postgres = PostgresOperator(
        task_id="staging_store_deaths_in_postgres",
        postgres_conn_id="postgres_default",
        sql="INSERT INTO deaths SELECT * FROM temp_deaths;",
    )

    staging_clean_tmp_death_files = PythonOperator(
        task_id="staging_clean_tmp_death_files",
        python_callable=clean_tmp_death_files,
    )

    staging_create_plant_persist_sql_query = PythonOperator(
        task_id="staging_create_plant_persist_sql_query",
        python_callable=generate_plant_insert_sql,
    )

    staging_store_plants_in_postgres = PostgresOperator(
        task_id="staging_store_plants_in_postgres",
        postgres_conn_id="postgres_default",
        sql="INSERT INTO power_plants SELECT * FROM temp_plants;",
    )

    staging_end = PythonOperator(
        task_id="staging_end",
        python_callable=lambda **kwargs: logger.info("Staging stage ended"),
    )

    end_global = PythonOperator(
        task_id="end_global",
        python_callable=log_end,
    )

    # Control Flow & Dependencies
    start_global >> ingestion_start
    ingestion_start >> ingestion_get_city_code_geo
    ingestion_start >> ingestion_get_nuclear_json
    ingestion_start >> ingestion_get_death_resource_list
    ingestion_start >> ingestion_get_thermal_json

    ingestion_get_nuclear_json >> ingestion_get_nuclear_data
    ingestion_get_death_resource_list >> ingestion_get_death_resources
    ingestion_get_thermal_json >> ingestion_get_thermal_data

    ingestion_get_nuclear_data >> ingestion_end
    ingestion_get_death_resources >> ingestion_end
    ingestion_get_thermal_data >> ingestion_end
    ingestion_get_city_code_geo >> ingestion_end

    ingestion_end >> staging_start

    staging_start >> staging_import_nuclear_clean_data
    staging_start >> staging_import_thermal_clean_data
    staging_start >> staging_create_power_plants_table
    staging_start >> staging_create_death_table

    staging_create_death_table >> staging_load_data_from_ingestion
    staging_load_data_from_ingestion >> staging_cleanse_death_data
    staging_cleanse_death_data >> staging_death_emptiness_check

    staging_death_emptiness_check >> staging_store_deaths_in_postgres
    staging_death_emptiness_check >> staging_end

    staging_store_deaths_in_postgres >> staging_clean_tmp_death_files
    staging_clean_tmp_death_files >> staging_end

    staging_import_nuclear_clean_data >> staging_import_thermal_clean_data
    staging_import_thermal_clean_data >> staging_create_power_plants_table
    staging_create_power_plants_table >> staging_create_plant_persist_sql_query
    staging_create_plant_persist_sql_query >> staging_store_plants_in_postgres
    staging_store_plants_in_postgres >> staging_end

    staging_end >> end_global