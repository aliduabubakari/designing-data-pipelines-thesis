import json
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import List

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.models.baseoperator import chain
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.redis.hooks.redis import RedisHook
from airflow.sensors.filesystem import FileSensor

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
}

with DAG(
    dag_id="M4TTRX__data-eng-project__global_dag",
    description="Process French government death-record and power-plant data",
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["government_data", "batch", "staged_etl"],
) as dag:

    # Top-level start and end markers
    start_global = EmptyOperator(task_id="start_global")
    end_global = EmptyOperator(task_id="end_global")

    # ========== Ingestion Pipeline ==========
    ingestion_start = EmptyOperator(task_id="ingestion_pipeline.start")
    ingestion_end = EmptyOperator(task_id="ingestion_pipeline.end")

    @task(task_id="ingestion_pipeline.get_city_code_geo")
    def get_city_code_geo():
        url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
        output_path = Path("dags/data/ingestion/city_geo_loc.csv")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        cmd = f"curl -L -o {output_path} {url}"
        subprocess.run(cmd, shell=True, check=True)
        return str(output_path)

    @task(task_id="ingestion_pipeline.get_nuclear_json")
    def get_nuclear_json():
        url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
        output_path = Path("dags/data/ingestion/nuclear_plants.json")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        cmd = f"curl -L -o {output_path} {url}"
        subprocess.run(cmd, shell=True, check=True)
        return str(output_path)

    @task(task_id="ingestion_pipeline.get_nuclear_data")
    def get_nuclear_data(**context):
        json_path = context["ti"].xcom_pull(task_ids="ingestion_pipeline.get_nuclear_json")
        with open(json_path, "r") as f:
            metadata = json.load(f)
        csv_url = None
        for resource in metadata.get("resources", []):
            if resource.get("format") == "csv":
                csv_url = resource.get("url")
                break
        if not csv_url:
            raise ValueError("No CSV resource found in nuclear metadata")
        output_path = Path("dags/data/ingestion/nuclear.csv")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        cmd = f"curl -L -o {output_path} {csv_url}"
        subprocess.run(cmd, shell=True, check=True)
        return str(output_path)

    @task(task_id="ingestion_pipeline.get_death_resource_list")
    def get_death_resource_list():
        url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
        output_path = Path("dags/data/ingestion/death_resources.json")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        response = requests.get(url)
        response.raise_for_status()
        with open(output_path, "w") as f:
            json.dump(response.json(), f)
        return str(output_path)

    @task(task_id="ingestion_pipeline.get_death_resources")
    def get_death_resources(**context):
        json_path = context["ti"].xcom_pull(task_ids="ingestion_pipeline.get_death_resource_list")
        with open(json_path, "r") as f:
            metadata = json.load(f)
        resources = metadata.get("resources", [])
        max_resources = 5
        downloaded_files = []
        output_dir = Path("dags/data/ingestion/")
        output_dir.mkdir(parents=True, exist_ok=True)
        for i, resource in enumerate(resources[:max_resources]):
            file_url = resource.get("url")
            if file_url:
                output_path = output_dir / f"death_{i:03d}.txt"
                cmd = f"curl -L -o {output_path} {file_url}"
                subprocess.run(cmd, shell=True, check=True)
                downloaded_files.append(str(output_path))
        return downloaded_files

    @task(task_id="ingestion_pipeline.get_thermal_json")
    def get_thermal_json():
        url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
        output_path = Path("dags/data/ingestion/thermal_plants.json")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        cmd = f"curl -L -o {output_path} {url}"
        subprocess.run(cmd, shell=True, check=True)
        return str(output_path)

    @task(task_id="ingestion_pipeline.get_thermal_data")
    def get_thermal_data(**context):
        json_path = context["ti"].xcom_pull(task_ids="ingestion_pipeline.get_thermal_json")
        with open(json_path, "r") as f:
            metadata = json.load(f)
        csv_url = None
        for resource in metadata.get("resources", []):
            if resource.get("format") == "csv":
                csv_url = resource.get("url")
                break
        if not csv_url:
            raise ValueError("No CSV resource found in thermal metadata")
        output_path = Path("dags/data/ingestion/thermal_plants_.csv")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        cmd = f"curl -L -o {output_path} {csv_url}"
        subprocess.run(cmd, shell=True, check=True)
        return str(output_path)

    # ========== Staging Pipeline ==========
    staging_start = EmptyOperator(task_id="staging_pipeline.start")
    staging_end = EmptyOperator(task_id="staging_pipeline.staging_end")

    @task(task_id="staging_pipeline.import_nuclear_clean_data")
    def import_nuclear_clean_data(**context):
        input_path = Path(context["ti"].xcom_pull(task_ids="ingestion_pipeline.get_nuclear_data"))
        output_path = Path("dags/data/staging/nuclear_clean_datas.csv")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        # Simplified cleaning: copy file (real implementation would transform)
        with open(input_path, "r") as src, open(output_path, "w") as dst:
            content = src.read()
            # Example transformation: ensure UTF-8 and strip extra spaces
            cleaned = content.encode("utf-8").decode("utf-8").strip()
            dst.write(cleaned)
        return str(output_path)

    @task(task_id="staging_pipeline.import_thermal_clean_data")
    def import_thermal_clean_data(**context):
        input_path = Path(context["ti"].xcom_pull(task_ids="ingestion_pipeline.get_thermal_data"))
        output_path = Path("dags/data/staging/thermal_plants_clean.csv")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with open(input_path, "r") as src, open(output_path, "w") as dst:
            content = src.read()
            cleaned = content.encode("utf-8").decode("utf-8").strip()
            dst.write(cleaned)
        return str(output_path)

    create_power_plants_table = PostgresOperator(
        task_id="staging_pipeline.create_power_plants_table",
        postgres_conn_id="postgres_default",
        sql="""
            CREATE TABLE IF NOT EXISTS power_plants (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255),
                type VARCHAR(50),
                capacity_mw FLOAT,
                location VARCHAR(255),
                region VARCHAR(100),
                department VARCHAR(10),
                latitude FLOAT,
                longitude FLOAT,
                operational_year INTEGER,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
    )

    create_death_table = PostgresOperator(
        task_id="staging_pipeline.create_death_table",
        postgres_conn_id="postgres_default",
        sql="""
            CREATE TABLE IF NOT EXISTS deaths (
                id SERIAL PRIMARY KEY,
                city_code VARCHAR(10),
                city_name VARCHAR(255),
                department VARCHAR(10),
                region VARCHAR(100),
                year INTEGER,
                month INTEGER,
                deaths_count INTEGER,
                latitude FLOAT,
                longitude FLOAT,
                recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
    )

    @task(task_id="staging_pipeline.load_data_from_ingestion")
    def load_data_from_ingestion(**context):
        death_files = context["ti"].xcom_pull(task_ids="ingestion_pipeline.get_death_resources")
        redis_hook = RedisHook(redis_conn_id="redis_default").get_conn()
        imported_key = "imported_death_files"
        raw_key = "death_raw"
        imported = redis_hook.get(imported_key)
        imported_list = json.loads(imported) if imported else []
        raw_data = []
        for file_path in death_files:
            if file_path not in imported_list:
                with open(file_path, "r") as f:
                    content = f.read()
                    raw_data.append(content)
                imported_list.append(file_path)
        if raw_data:
            redis_hook.set(raw_key, json.dumps(raw_data))
        redis_hook.set(imported_key, json.dumps(imported_list))
        return raw_key

    @task(task_id="staging_pipeline.cleanse_death_data")
    def cleanse_death_data(**context):
        redis_key = context["ti"].xcom_pull(task_ids="staging_pipeline.load_data_from_ingestion")
        city_geo_path = Path(context["ti"].xcom_pull(task_ids="ingestion_pipeline.get_city_code_geo"))
        redis_hook = RedisHook(redis_conn_id="redis_default").get_conn()
        raw_data_json = redis_hook.get(redis_key)
        if not raw_data_json:
            return None
        raw_data = json.loads(raw_data_json)
        city_lookup = {}
        with open(city_geo_path, "r", encoding="utf-8") as f:
            next(f)  # skip header
            for line in f:
                parts = line.strip().split(",")
                if len(parts) >= 6:
                    code = parts[0]
                    city = parts[1]
                    dept = parts[2]
                    region = parts[3]
                    lat = parts[4] if len(parts) > 4 else None
                    lon = parts[5] if len(parts) > 5 else None
                    city_lookup[code] = (city, dept, region, lat, lon)
        sql_dir = Path("dags/sql/tmp/")
        sql_dir.mkdir(parents=True, exist_ok=True)
        output_path = sql_dir / "death_insert.sql"
        with open(output_path, "w") as f:
            f.write("INSERT INTO deaths (city_code, city_name, department, region, year, month, deaths_count, latitude, longitude) VALUES\n")
            values = []
            for raw in raw_data:
                lines = raw.strip().split("\n")
                for line in lines:
                    if line.strip():
                        parts = line.split(",")
                        if len(parts) >= 4:
                            code = parts[0]
                            year = int(parts[1])
                            month = int(parts[2])
                            count = int(parts[3])
                            city_info = city_lookup.get(code, ("Unknown", "Unknown", "Unknown", None, None))
                            city_name, dept, region, lat, lon = city_info
                            values.append(f"('{code}', '{city_name}', '{dept}', '{region}', {year}, {month}, {count}, {lat or 'NULL'}, {lon or 'NULL'})")
            f.write(",\n".join(values) + ";\n")
        return str(output_path)

    def death_emptiness_check_func(**context):
        sql_path = context["ti"].xcom_pull(task_ids="staging_pipeline.cleanse_death_data")
        if not sql_path:
            return "staging_pipeline.staging_end"
        with open(sql_path, "r") as f:
            content = f.read()
        if "VALUES" in content and len(content.strip()) > 100:
            return "staging_pipeline.store_deaths_in_postgres"
        else:
            return "staging_pipeline.staging_end"

    death_emptiness_check = BranchPythonOperator(
        task_id="staging_pipeline.death_emptiness_check",
        python_callable=death_emptiness_check_func,
    )

    store_deaths_in_postgres = PostgresOperator(
        task_id="staging_pipeline.store_deaths_in_postgres",
        postgres_conn_id="postgres_default",
        sql="""
            {% set sql_path = ti.xcom_pull(task_ids='staging_pipeline.cleanse_death_data') %}
            {% if sql_path %}
                {{ task_instance.xcom_pull(task_ids='staging_pipeline.cleanse_death_data') }}
            {% endif %}
        """,
    )

    @task(task_id="staging_pipeline.clean_tmp_death_files")
    def clean_tmp_death_files(**context):
        redis_key = context["ti"].xcom_pull(task_ids="staging_pipeline.load_data_from_ingestion")
        sql_path = context["ti"].xcom_pull(task_ids="staging_pipeline.cleanse_death_data")
        redis_hook = RedisHook(redis_conn_id="redis_default").get_conn()
        redis_hook.delete(redis_key)
        imported_key = "imported_death_files"
        redis_hook.delete(imported_key)
        if sql_path and os.path.exists(sql_path):
            os.remove(sql_path)
        return "cleaned"

    @task(task_id="staging_pipeline.create_plant_persist_sql_query")
    def create_plant_persist_sql_query(**context):
        thermal_path = Path(context["ti"].xcom_pull(task_ids="staging_pipeline.import_thermal_clean_data"))
        nuclear_path = Path(context["ti"].xcom_pull(task_ids="staging_pipeline.import_nuclear_clean_data"))
        sql_dir = Path("dags/sql/tmp/")
        sql_dir.mkdir(parents=True, exist_ok=True)
        output_path = sql_dir / "plant_insert.sql"
        with open(output_path, "w") as f:
            f.write("INSERT INTO power_plants (name, type, capacity_mw, location, region, department, latitude, longitude, operational_year) VALUES\n")
            values = []
            # Simplified: read CSV and generate values (real impl would parse properly)
            for file_path, plant_type in [(thermal_path, "thermal"), (nuclear_path, "nuclear")]:
                if file_path.exists():
                    with open(file_path, "r") as csv_file:
                        lines = csv_file.readlines()
                        for line in lines[1:]:  # skip header
                            parts = line.strip().split(",")
                            if len(parts) >= 9:
                                name = parts[0].replace("'", "''")
                                capacity = parts[1] if parts[1] else "NULL"
                                location = parts[2].replace("'", "''")
                                region = parts[3].replace("'", "''")
                                dept = parts[4].replace("'", "''")
                                lat = parts[5] if parts[5] else "NULL"
                                lon = parts[6] if parts[6] else "NULL"
                                year = parts[7] if parts[7] else "NULL"
                                values.append(f"('{name}', '{plant_type}', {capacity}, '{location}', '{region}', '{dept}', {lat}, {lon}, {year})")
            f.write(",\n".join(values) + ";\n")
        return str(output_path)

    store_plants_in_postgres = PostgresOperator(
        task_id="staging_pipeline.store_plants_in_postgres",
        postgres_conn_id="postgres_default",
        sql="""
            {% set sql_path = ti.xcom_pull(task_ids='staging_pipeline.create_plant_persist_sql_query') %}
            {% if sql_path %}
                {{ task_instance.xcom_pull(task_ids='staging_pipeline.create_plant_persist_sql_query') }}
            {% endif %}
        """,
    )

    # ========== Dependencies ==========
    # Top-level flow
    start_global >> ingestion_start
    ingestion_end >> staging_start
    staging_end >> end_global

    # Ingestion pipeline
    ingestion_start >> [
        get_city_code_geo(),
        get_nuclear_json(),
        get_death_resource_list(),
        get_thermal_json(),
    ]
    get_nuclear_json() >> get_nuclear_data()
    get_death_resource_list() >> get_death_resources()
    get_thermal_json() >> get_thermal_data()
    [get_nuclear_data(), get_death_resources(), get_thermal_data(), get_city_code_geo()] >> ingestion_end

    # Staging pipeline
    staging_start >> [
        import_nuclear_clean_data(),
        import_thermal_clean_data(),
        create_power_plants_table,
        create_death_table,
    ]
    import_nuclear_clean_data() >> import_thermal_clean_data()
    import_thermal_clean_data() >> create_power_plants_table
    create_power_plants_table >> create_plant_persist_sql_query()
    create_plant_persist_sql_query() >> store_plants_in_postgres
    store_plants_in_postgres >> staging_end

    create_death_table >> load_data_from_ingestion()
    load_data_from_ingestion() >> cleanse_death_data()
    cleanse_death_data() >> death_emptiness_check
    death_emptiness_check >> [store_deaths_in_postgres, staging_end]
    store_deaths_in_postgres >> clean_tmp_death_files()
    clean_tmp_death_files() >> staging_end