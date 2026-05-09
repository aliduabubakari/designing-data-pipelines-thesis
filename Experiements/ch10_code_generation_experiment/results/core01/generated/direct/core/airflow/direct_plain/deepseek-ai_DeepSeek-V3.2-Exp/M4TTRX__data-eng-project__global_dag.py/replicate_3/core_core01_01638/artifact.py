import os
import json
import requests
import pandas as pd
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional
import redis
import subprocess

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# Define the DAG
with DAG(
    dag_id='M4TTRX__data-eng-project__global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['government_data', 'etl'],
) as dag:

    # Top-level start and end markers
    start_global = EmptyOperator(task_id='start_global')
    end_global = EmptyOperator(task_id='end_global')

    # Define paths
    DATA_DIR = Path('/opt/airflow/dags/data')
    SQL_DIR = Path('/opt/airflow/dags/sql')
    INGESTION_DIR = DATA_DIR / 'ingestion'
    STAGING_DIR = DATA_DIR / 'staging'
    SQL_TMP_DIR = SQL_DIR / 'tmp'

    # Ensure directories exist
    INGESTION_DIR.mkdir(parents=True, exist_ok=True)
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    SQL_TMP_DIR.mkdir(parents=True, exist_ok=True)

    # Task group for ingestion pipeline
    with TaskGroup(group_id='ingestion_pipeline') as ingestion_pipeline:
        # Start marker for ingestion
        ingestion_start = EmptyOperator(task_id='start')

        # Task: Download city geographic location data
        def download_city_geo():
            url = "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"
            output_path = INGESTION_DIR / "city_geo_loc.csv"
            subprocess.run(["curl", "-L", "-o", str(output_path), url], check=True)

        get_city_code_geo = PythonOperator(
            task_id='get_city_code_geo',
            python_callable=download_city_geo,
        )

        # Task: Download nuclear plant metadata
        def download_nuclear_json():
            url = "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"
            output_path = INGESTION_DIR / "nuclear_plants.json"
            subprocess.run(["curl", "-L", "-o", str(output_path), url], check=True)

        get_nuclear_json = PythonOperator(
            task_id='get_nuclear_json',
            python_callable=download_nuclear_json,
        )

        # Task: Extract nuclear plant CSV data from metadata
        def extract_nuclear_data():
            json_path = INGESTION_DIR / "nuclear_plants.json"
            with open(json_path, 'r') as f:
                data = json.load(f)
            
            # Find CSV resource
            csv_url = None
            for resource in data.get('resources', []):
                if resource.get('format') == 'csv':
                    csv_url = resource.get('url')
                    break
            
            if not csv_url:
                raise ValueError("No CSV resource found in nuclear metadata")
            
            output_path = INGESTION_DIR / "nuclear.csv"
            response = requests.get(csv_url)
            response.raise_for_status()
            
            with open(output_path, 'wb') as f:
                f.write(response.content)

        get_nuclear_data = PythonOperator(
            task_id='get_nuclear_data',
            python_callable=extract_nuclear_data,
        )

        # Task: Fetch death resource list
        def fetch_death_resource_list():
            url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
            response = requests.get(url)
            response.raise_for_status()
            data = response.json()
            
            output_path = INGESTION_DIR / "death_resources.json"
            with open(output_path, 'w') as f:
                json.dump(data, f)

        get_death_resource_list = PythonOperator(
            task_id='get_death_resource_list',
            python_callable=fetch_death_resource_list,
        )

        # Task: Download death data files
        def download_death_resources(max_resource=5):
            json_path = INGESTION_DIR / "death_resources.json"
            with open(json_path, 'r') as f:
                data = json.load(f)
            
            # Find text file resources
            text_resources = []
            for resource in data.get('resources', []):
                if resource.get('format') == 'txt' or resource.get('title', '').endswith('.txt'):
                    text_resources.append(resource)
            
            # Download up to max_resource files
            for i, resource in enumerate(text_resources[:max_resource]):
                url = resource.get('url')
                if url:
                    output_path = INGESTION_DIR / f"death_{i:03d}.txt"
                    response = requests.get(url)
                    response.raise_for_status()
                    
                    with open(output_path, 'wb') as f:
                        f.write(response.content)

        get_death_resources = PythonOperator(
            task_id='get_death_resources',
            python_callable=download_death_resources,
            op_kwargs={'max_resource': 5},
        )

        # Task: Download thermal plant metadata
        def download_thermal_json():
            url = "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"
            output_path = INGESTION_DIR / "thermal_plants.json"
            subprocess.run(["curl", "-L", "-o", str(output_path), url], check=True)

        get_thermal_json = PythonOperator(
            task_id='get_thermal_json',
            python_callable=download_thermal_json,
        )

        # Task: Extract thermal plant CSV data from metadata
        def extract_thermal_data():
            json_path = INGESTION_DIR / "thermal_plants.json"
            with open(json_path, 'r') as f:
                data = json.load(f)
            
            # Find CSV resource
            csv_url = None
            for resource in data.get('resources', []):
                if resource.get('format') == 'csv':
                    csv_url = resource.get('url')
                    break
            
            if not csv_url:
                raise ValueError("No CSV resource found in thermal metadata")
            
            output_path = INGESTION_DIR / "thermal_plants_.csv"
            response = requests.get(csv_url)
            response.raise_for_status()
            
            with open(output_path, 'wb') as f:
                f.write(response.content)

        get_thermal_data = PythonOperator(
            task_id='get_thermal_data',
            python_callable=extract_thermal_data,
        )

        # End marker for ingestion
        ingestion_end = EmptyOperator(task_id='end')

        # Define dependencies within ingestion pipeline
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data
        get_death_resource_list >> get_death_resources
        get_thermal_json >> get_thermal_data
        [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end

    # Task group for staging pipeline
    with TaskGroup(group_id='staging_pipeline') as staging_pipeline:
        # Start marker for staging
        staging_start = EmptyOperator(task_id='start')

        # Task: Clean nuclear plant data
        def clean_nuclear_data():
            input_path = INGESTION_DIR / "nuclear.csv"
            output_path = STAGING_DIR / "nuclear_clean_datas.csv"
            
            df = pd.read_csv(input_path)
            # Basic cleaning - remove duplicates, handle missing values
            df_clean = df.drop_duplicates()
            df_clean = df_clean.fillna('')
            
            df_clean.to_csv(output_path, index=False)

        import_nuclear_clean_data = PythonOperator(
            task_id='import_nuclear_clean_data',
            python_callable=clean_nuclear_data,
        )

        # Task: Clean thermal plant data
        def clean_thermal_data():
            input_path = INGESTION_DIR / "thermal_plants_.csv"
            output_path = STAGING_DIR / "thermal_plants_clean.csv"
            
            df = pd.read_csv(input_path)
            # Basic cleaning - remove duplicates, handle missing values
            df_clean = df.drop_duplicates()
            df_clean = df_clean.fillna('')
            
            df_clean.to_csv(output_path, index=False)

        import_thermal_clean_data = PythonOperator(
            task_id='import_thermal_clean_data',
            python_callable=clean_thermal_data,
        )

        # Task: Create power plants table
        create_power_plants_table = PostgresOperator(
            task_id='create_power_plants_table',
            postgres_conn_id='postgres_default',
            sql="""
            CREATE TABLE IF NOT EXISTS power_plants (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255),
                type VARCHAR(50),
                capacity_mw DECIMAL(10,2),
                location VARCHAR(255),
                region VARCHAR(100),
                operational_year INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """,
        )

        # Task: Create deaths table
        create_death_table = PostgresOperator(
            task_id='create_death_table',
            postgres_conn_id='postgres_default',
            sql="""
            CREATE TABLE IF NOT EXISTS deaths (
                id SERIAL PRIMARY KEY,
                record_id VARCHAR(100),
                date_of_death DATE,
                city_code VARCHAR(10),
                age INTEGER,
                gender VARCHAR(10),
                cause VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """,
        )

        # Task: Load death data files and track in Redis
        def load_death_data_to_redis():
            # Connect to Redis
            redis_client = redis.Redis(host='redis', port=6379, db=0)
            
            # Find death files
            death_files = list(INGESTION_DIR.glob("death_*.txt"))
            
            imported_files = []
            for file_path in death_files:
                with open(file_path, 'r', encoding='utf-8') as f:
                    content = f.read()
                
                # Store in Redis with file name as part of key
                file_key = f"death_raw:{file_path.name}"
                redis_client.set(file_key, content)
                imported_files.append(file_path.name)
            
            # Track imported files
            redis_client.set("imported_death_files", json.dumps(imported_files))

        load_data_from_ingestion = PythonOperator(
            task_id='load_data_from_ingestion',
            python_callable=load_death_data_to_redis,
        )

        # Task: Cleanse death data and generate SQL
        def cleanse_death_data():
            # Connect to Redis
            redis_client = redis.Redis(host='redis', port=6379, db=0)
            
            # Get imported files list
            imported_files_json = redis_client.get("imported_death_files")
            if imported_files_json:
                imported_files = json.loads(imported_files_json)
            else:
                imported_files = []
            
            # Read city geo data
            city_geo_path = INGESTION_DIR / "city_geo_loc.csv"
            city_df = pd.read_csv(city_geo_path)
            
            # Process each death file
            sql_statements = []
            for file_name in imported_files:
                file_key = f"death_raw:{file_name}"
                content = redis_client.get(file_key)
                if content:
                    # Parse death data (simplified example)
                    lines = content.decode('utf-8').split('\n')
                    for line in lines:
                        if line.strip():
                            # Example parsing - adjust based on actual format
                            parts = line.split('|')
                            if len(parts) >= 4:
                                record_id = parts[0]
                                date_str = parts[1]
                                city_code = parts[2]
                                age = parts[3] if len(parts) > 3 else 'NULL'
                                
                                # Generate SQL insert statement
                                sql = f"INSERT INTO deaths (record_id, date_of_death, city_code, age) VALUES ('{record_id}', '{date_str}', '{city_code}', {age});"
                                sql_statements.append(sql)
            
            # Write SQL to file
            sql_output_path = SQL_TMP_DIR / "death_insert.sql"
            with open(sql_output_path, 'w') as f:
                f.write('\n'.join(sql_statements))

        cleanse_death_data_task = PythonOperator(
            task_id='cleanse_death_data',
            python_callable=cleanse_death_data,
        )

        # Task: Check if death data is empty
        def check_death_data_empty():
            sql_path = SQL_TMP_DIR / "death_insert.sql"
            
            if not sql_path.exists():
                return 'staging_end'
            
            with open(sql_path, 'r') as f:
                content = f.read().strip()
            
            if not content:
                return 'staging_end'
            else:
                return 'store_deaths_in_postgres'

        death_emptiness_check = BranchPythonOperator(
            task_id='death_emptiness_check',
            python_callable=check_death_data_empty,
        )

        # Task: Store death data in PostgreSQL
        store_deaths_in_postgres = PostgresOperator(
            task_id='store_deaths_in_postgres',
            postgres_conn_id='postgres_default',
            sql="{{ task_instance.xcom_pull(task_ids='staging_pipeline.cleanse_death_data') }}",
        )

        # Task: Clean temporary death files
        def clean_temp_death_files():
            # Connect to Redis
            redis_client = redis.Redis(host='redis', port=6379, db=0)
            
            # Get imported files list
            imported_files_json = redis_client.get("imported_death_files")
            if imported_files_json:
                imported_files = json.loads(imported_files_json)
                
                # Delete Redis keys
                for file_name in imported_files:
                    file_key = f"death_raw:{file_name}"
                    redis_client.delete(file_key)
                
                # Delete imported files list
                redis_client.delete("imported_death_files")
            
            # Delete SQL file
            sql_path = SQL_TMP_DIR / "death_insert.sql"
            if sql_path.exists():
                sql_path.unlink()

        clean_tmp_death_files = PythonOperator(
            task_id='clean_tmp_death_files',
            python_callable=clean_temp_death_files,
        )

        # Task: Generate plant SQL insertion statements
        def generate_plant_sql():
            # Read cleaned data
            nuclear_path = STAGING_DIR / "nuclear_clean_datas.csv"
            thermal_path = STAGING_DIR / "thermal_plants_clean.csv"
            
            nuclear_df = pd.read_csv(nuclear_path)
            thermal_df = pd.read_csv(thermal_path)
            
            sql_statements = []
            
            # Process nuclear data
            for _, row in nuclear_df.iterrows():
                sql = f"""
                INSERT INTO power_plants (name, type, capacity_mw, location, region, operational_year)
                VALUES ('{row.get('name', '')}', 'nuclear', {row.get('capacity', 0)}, 
                       '{row.get('location', '')}', '{row.get('region', '')}', 
                       {row.get('year', 0)});
                """
                sql_statements.append(sql)
            
            # Process thermal data
            for _, row in thermal_df.iterrows():
                sql = f"""
                INSERT INTO power_plants (name, type, capacity_mw, location, region, operational_year)
                VALUES ('{row.get('name', '')}', 'thermal', {row.get('capacity', 0)}, 
                       '{row.get('location', '')}', '{row.get('region', '')}', 
                       {row.get('year', 0)});
                """
                sql_statements.append(sql)
            
            # Write SQL to file
            sql_output_path = SQL_TMP_DIR / "plant_insert.sql"
            with open(sql_output_path, 'w') as f:
                f.write('\n'.join(sql_statements))

        create_plant_persist_sql_query = PythonOperator(
            task_id='create_plant_persist_sql_query',
            python_callable=generate_plant_sql,
        )

        # Task: Store plant data in PostgreSQL
        store_plants_in_postgres = PostgresOperator(
            task_id='store_plants_in_postgres',
            postgres_conn_id='postgres_default',
            sql="{{ task_instance.xcom_pull(task_ids='staging_pipeline.create_plant_persist_sql_query') }}",
        )

        # End marker for staging
        staging_end = EmptyOperator(task_id='staging_end', trigger_rule='none_failed')

        # Define dependencies within staging pipeline
        staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
        import_nuclear_clean_data >> import_thermal_clean_data
        import_thermal_clean_data >> create_power_plants_table
        create_power_plants_table >> create_plant_persist_sql_query
        create_plant_persist_sql_query >> store_plants_in_postgres
        store_plants_in_postgres >> staging_end
        
        create_death_table >> load_data_from_ingestion
        load_data_from_ingestion >> cleanse_death_data_task
        cleanse_death_data_task >> death_emptiness_check
        death_emptiness_check >> [store_deaths_in_postgres, staging_end]
        store_deaths_in_postgres >> clean_tmp_death_files
        clean_tmp_death_files >> staging_end

    # Define top-level dependencies
    start_global >> ingestion_pipeline
    ingestion_pipeline >> staging_pipeline
    staging_pipeline >> end_global