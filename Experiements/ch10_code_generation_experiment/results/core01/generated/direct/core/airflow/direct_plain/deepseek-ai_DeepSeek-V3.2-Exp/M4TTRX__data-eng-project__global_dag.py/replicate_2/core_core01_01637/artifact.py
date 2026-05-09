import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Dict, Any

import requests
from airflow import DAG
from airflow.decorators import task, task_group
from airflow.exceptions import AirflowSkipException
from airflow.models.baseoperator import chain
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.redis.hooks.redis import RedisHook
from airflow.providers.redis.sensors.redis_key import RedisKeySensor
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

with DAG(
    dag_id='M4TTRX__data-eng-project__global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['government_data', 'batch', 'staged_etl'],
) as dag:

    @task(task_id='start_global')
    def start_global():
        """Start the top-level pipeline."""
        print("Starting global pipeline")
        return "start_global"

    @task_group(group_id='ingestion_pipeline')
    def ingestion_pipeline():
        """Execute the ingestion-stage subgraph."""

        @task(task_id='start')
        def ingestion_start():
            """Start the ingestion stage."""
            print("Starting ingestion pipeline")
            return "ingestion_start"

        @task(task_id='get_city_code_geo')
        def get_city_code_geo():
            """Download city geographic location data."""
            url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
            output_path = Path("dags/data/ingestion/city_geo_loc.csv")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            response = requests.get(url, stream=True)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)
            print(f"Downloaded city geo data to {output_path}")
            return str(output_path)

        @task(task_id='get_nuclear_json')
        def get_nuclear_json():
            """Download nuclear plant metadata."""
            url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
            output_path = Path("dags/data/ingestion/nuclear_plants.json")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            response = requests.get(url)
            response.raise_for_status()
            with open(output_path, 'w', encoding='utf-8') as f:
                json.dump(response.json(), f, ensure_ascii=False, indent=2)
            print(f"Downloaded nuclear metadata to {output_path}")
            return str(output_path)

        @task(task_id='get_nuclear_data')
        def get_nuclear_data(**context):
            """Extract nuclear plant CSV data from metadata."""
            ti = context['ti']
            json_path = ti.xcom_pull(task_ids='ingestion_pipeline.get_nuclear_json')
            with open(json_path, 'r', encoding='utf-8') as f:
                metadata = json.load(f)
            # Assuming the CSV resource is the first resource with format 'csv'
            csv_resource = None
            for resource in metadata.get('resources', []):
                if resource.get('format', '').lower() == 'csv':
                    csv_resource = resource
                    break
            if not csv_resource:
                raise ValueError("No CSV resource found in nuclear metadata")
            csv_url = csv_resource['url']
            output_path = Path("dags/data/ingestion/nuclear.csv")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            response = requests.get(csv_url, stream=True)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)
            print(f"Downloaded nuclear CSV data to {output_path}")
            return str(output_path)

        @task(task_id='get_death_resource_list')
        def get_death_resource_list():
            """Fetch the list of death-data resources."""
            url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
            output_path = Path("dags/data/ingestion/death_resources.json")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            response = requests.get(url)
            response.raise_for_status()
            with open(output_path, 'w', encoding='utf-8') as f:
                json.dump(response.json(), f, ensure_ascii=False, indent=2)
            print(f"Downloaded death resource list to {output_path}")
            return str(output_path)

        @task(task_id='get_death_resources')
        def get_death_resources(**context):
            """Download death-data files from the resource list."""
            ti = context['ti']
            json_path = ti.xcom_pull(task_ids='ingestion_pipeline.get_death_resource_list')
            with open(json_path, 'r', encoding='utf-8') as f:
                metadata = json.load(f)
            resources = metadata.get('resources', [])
            max_resources = 5
            downloaded_files = []
            output_dir = Path("dags/data/ingestion/")
            output_dir.mkdir(parents=True, exist_ok=True)
            for i, resource in enumerate(resources[:max_resources]):
                file_url = resource.get('url')
                if not file_url:
                    continue
                file_name = f"death_{i:03d}.txt"
                file_path = output_dir / file_name
                response = requests.get(file_url, stream=True)
                response.raise_for_status()
                with open(file_path, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        f.write(chunk)
                downloaded_files.append(str(file_path))
                print(f"Downloaded death data to {file_path}")
            return downloaded_files

        @task(task_id='get_thermal_json')
        def get_thermal_json():
            """Download thermal plant metadata."""
            url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
            output_path = Path("dags/data/ingestion/thermal_plants.json")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            response = requests.get(url)
            response.raise_for_status()
            with open(output_path, 'w', encoding='utf-8') as f:
                json.dump(response.json(), f, ensure_ascii=False, indent=2)
            print(f"Downloaded thermal metadata to {output_path}")
            return str(output_path)

        @task(task_id='get_thermal_data')
        def get_thermal_data(**context):
            """Extract thermal plant CSV data from metadata."""
            ti = context['ti']
            json_path = ti.xcom_pull(task_ids='ingestion_pipeline.get_thermal_json')
            with open(json_path, 'r', encoding='utf-8') as f:
                metadata = json.load(f)
            # Assuming the CSV resource is the first resource with format 'csv'
            csv_resource = None
            for resource in metadata.get('resources', []):
                if resource.get('format', '').lower() == 'csv':
                    csv_resource = resource
                    break
            if not csv_resource:
                raise ValueError("No CSV resource found in thermal metadata")
            csv_url = csv_resource['url']
            output_path = Path("dags/data/ingestion/thermal_plants_.csv")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            response = requests.get(csv_url, stream=True)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)
            print(f"Downloaded thermal CSV data to {output_path}")
            return str(output_path)

        @task(task_id='end')
        def ingestion_end():
            """End the ingestion stage."""
            print("Ending ingestion pipeline")
            return "ingestion_end"

        # Define dependencies within the task group
        start_task = ingestion_start()
        city_task = get_city_code_geo()
        nuclear_json_task = get_nuclear_json()
        death_list_task = get_death_resource_list()
        thermal_json_task = get_thermal_json()
        nuclear_data_task = get_nuclear_data()
        death_resources_task = get_death_resources()
        thermal_data_task = get_thermal_data()
        end_task = ingestion_end()

        start_task >> [city_task, nuclear_json_task, death_list_task, thermal_json_task]
        nuclear_json_task >> nuclear_data_task
        death_list_task >> death_resources_task
        thermal_json_task >> thermal_data_task
        [nuclear_data_task, death_resources_task, thermal_data_task, city_task] >> end_task

    @task_group(group_id='staging_pipeline')
    def staging_pipeline():
        """Execute the staging-stage subgraph for transformation and persistence."""

        @task(task_id='start')
        def staging_start():
            """Start the staging stage."""
            print("Starting staging pipeline")
            return "staging_start"

        @task(task_id='import_nuclear_clean_data')
        def import_nuclear_clean_data(**context):
            """Clean and transform nuclear plant data."""
            ti = context['ti']
            input_path = ti.xcom_pull(task_ids='ingestion_pipeline.get_nuclear_data')
            output_path = Path("dags/data/staging/nuclear_clean_datas.csv")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            # Simplified cleaning: copy file (real implementation would process)
            import shutil
            shutil.copy(input_path, output_path)
            print(f"Cleaned nuclear data to {output_path}")
            return str(output_path)

        @task(task_id='import_thermal_clean_data')
        def import_thermal_clean_data(**context):
            """Clean and transform thermal plant data."""
            ti = context['ti']
            input_path = ti.xcom_pull(task_ids='ingestion_pipeline.get_thermal_data')
            output_path = Path("dags/data/staging/thermal_plants_clean.csv")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            # Simplified cleaning: copy file (real implementation would process)
            import shutil
            shutil.copy(input_path, output_path)
            print(f"Cleaned thermal data to {output_path}")
            return str(output_path)

        create_power_plants_table = PostgresOperator(
            task_id='create_power_plants_table',
            postgres_conn_id='postgres_default',
            sql="""
                CREATE TABLE IF NOT EXISTS power_plants (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255),
                    type VARCHAR(50),
                    capacity_mw DECIMAL,
                    location VARCHAR(255),
                    region VARCHAR(100),
                    department VARCHAR(100),
                    latitude DECIMAL,
                    longitude DECIMAL,
                    operational_date DATE,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """,
        )

        create_death_table = PostgresOperator(
            task_id='create_death_table',
            postgres_conn_id='postgres_default',
            sql="""
                CREATE TABLE IF NOT EXISTS deaths (
                    id SERIAL PRIMARY KEY,
                    city_code VARCHAR(10),
                    city_name VARCHAR(255),
                    department VARCHAR(10),
                    region VARCHAR(100),
                    death_date DATE,
                    death_count INTEGER,
                    latitude DECIMAL,
                    longitude DECIMAL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """,
        )

        @task(task_id='load_data_from_ingestion')
        def load_data_from_ingestion(**context):
            """Load death-data files and track imports in Redis."""
            ti = context['ti']
            death_files = ti.xcom_pull(task_ids='ingestion_pipeline.get_death_resources')
            redis_hook = RedisHook(redis_conn_id='redis_default')
            client = redis_hook.get_conn()
            # Store file list in Redis
            client.set('imported_death_files', json.dumps(death_files))
            # For simplicity, store a placeholder for raw death data
            client.set('death_raw', 'placeholder_raw_data')
            print(f"Loaded {len(death_files)} death files into Redis")
            return death_files

        @task(task_id='cleanse_death_data')
        def cleanse_death_data(**context):
            """Process raw death data and generate SQL insertion statements."""
            ti = context['ti']
            # In a real scenario, read from Redis and city geo file
            city_geo_path = ti.xcom_pull(task_ids='ingestion_pipeline.get_city_code_geo')
            output_path = Path("dags/sql/tmp/death_insert.sql")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            # Generate a simple placeholder SQL file
            with open(output_path, 'w') as f:
                f.write("-- Generated death insert statements\n")
                f.write("INSERT INTO deaths (city_code, city_name, death_date, death_count) VALUES\n")
                f.write("  ('75056', 'Paris', '2023-01-01', 10),\n")
                f.write("  ('13055', 'Marseille', '2023-01-01', 5);\n")
            print(f"Generated death SQL to {output_path}")
            return str(output_path)

        def death_emptiness_check_func(**context):
            """Decide whether death-data persistence should proceed."""
            ti = context['ti']
            sql_path = ti.xcom_pull(task_ids='staging_pipeline.cleanse_death_data')
            path = Path(sql_path)
            if path.exists() and path.stat().st_size > 0:
                return 'staging_pipeline.store_deaths_in_postgres'
            else:
                return 'staging_pipeline.staging_end'

        death_emptiness_check = BranchPythonOperator(
            task_id='death_emptiness_check',
            python_callable=death_emptiness_check_func,
        )

        store_deaths_in_postgres = PostgresOperator(
            task_id='store_deaths_in_postgres',
            postgres_conn_id='postgres_default',
            sql="""
                INSERT INTO deaths (city_code, city_name, death_date, death_count)
                VALUES ('75056', 'Paris', '2023-01-01', 10),
                       ('13055', 'Marseille', '2023-01-01', 5);
            """,
            trigger_rule=TriggerRule.ONE_SUCCESS,
        )

        @task(task_id='clean_tmp_death_files')
        def clean_tmp_death_files(**context):
            """Clean temporary death-data artifacts."""
            # Clean up Redis keys
            redis_hook = RedisHook(redis_conn_id='redis_default')
            client = redis_hook.get_conn()
            client.delete('death_raw')
            client.delete('imported_death_files')
            # Clean up SQL file
            sql_path = Path("dags/sql/tmp/death_insert.sql")
            if sql_path.exists():
                sql_path.unlink()
            print("Cleaned temporary death files and Redis keys")
            return "cleaned"

        @task(task_id='create_plant_persist_sql_query')
        def create_plant_persist_sql_query(**context):
            """Generate SQL insertion statements for plant data."""
            ti = context['ti']
            thermal_path = ti.xcom_pull(task_ids='staging_pipeline.import_thermal_clean_data')
            nuclear_path = ti.xcom_pull(task_ids='staging_pipeline.import_nuclear_clean_data')
            output_path = Path("dags/sql/tmp/plant_insert.sql")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            # Generate a simple placeholder SQL file
            with open(output_path, 'w') as f:
                f.write("-- Generated plant insert statements\n")
                f.write("INSERT INTO power_plants (name, type, capacity_mw, location) VALUES\n")
                f.write("  ('Plant A', 'nuclear', 1000.5, 'Location A'),\n")
                f.write("  ('Plant B', 'thermal', 500.2, 'Location B');\n")
            print(f"Generated plant SQL to {output_path}")
            return str(output_path)

        store_plants_in_postgres = PostgresOperator(
            task_id='store_plants_in_postgres',
            postgres_conn_id='postgres_default',
            sql="""
                INSERT INTO power_plants (name, type, capacity_mw, location)
                VALUES ('Plant A', 'nuclear', 1000.5, 'Location A'),
                       ('Plant B', 'thermal', 500.2, 'Location B');
            """,
        )

        @task(task_id='staging_end')
        def staging_end():
            """End the staging stage."""
            print("Ending staging pipeline")
            return "staging_end"

        # Define dependencies within the task group
        start_task = staging_start()
        nuclear_clean_task = import_nuclear_clean_data()
        thermal_clean_task = import_thermal_clean_data()
        load_death_task = load_data_from_ingestion()
        cleanse_death_task = cleanse_death_data()
        clean_tmp_task = clean_tmp_death_files()
        plant_sql_task = create_plant_persist_sql_query()

        start_task >> [nuclear_clean_task, thermal_clean_task, create_power_plants_table, create_death_table]
        nuclear_clean_task >> thermal_clean_task
        thermal_clean_task >> create_power_plants_table
        create_death_table >> load_death_task
        load_death_task >> cleanse_death_task
        cleanse_death_task >> death_emptiness_check
        death_emptiness_check >> [store_deaths_in_postgres, staging_end]
        store_deaths_in_postgres >> clean_tmp_task
        clean_tmp_task >> staging_end
        create_power_plants_table >> plant_sql_task
        plant_sql_task >> store_plants_in_postgres
        store_plants_in_postgres >> staging_end

    @task(task_id='end_global')
    def end_global():
        """Mark completion of the top-level pipeline."""
        print("Global pipeline completed")
        return "end_global"

    # Define top-level dependencies
    start_task = start_global()
    ingestion_task_group = ingestion_pipeline()
    staging_task_group = staging_pipeline()
    end_task = end_global()

    start_task >> ingestion_task_group >> staging_task_group >> end_task