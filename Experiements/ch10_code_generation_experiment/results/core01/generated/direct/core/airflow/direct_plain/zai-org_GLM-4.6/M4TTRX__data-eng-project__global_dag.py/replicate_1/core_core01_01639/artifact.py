from __future__ import annotations

import json
import os
import glob
import redis
import requests
import pandas as pd
from datetime import datetime, timedelta
from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2023, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
}

def extract_nuclear_data():
    """Extract nuclear plant CSV data from metadata JSON."""
    input_file = "/opt/airflow/dags/data/ingestion/nuclear_plants.json"
    output_file = "/opt/airflow/dags/data/ingestion/nuclear.csv"
    
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    
    with open(input_file, "r") as f:
        data = json.load(f)
    
    # Find the CSV resource URL
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if csv_url:
        response = requests.get(csv_url)
        with open(output_file, "w") as f:
            f.write(response.text)

def fetch_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_file = "/opt/airflow/dags/data/ingestion/death_resources.json"
    
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    
    response = requests.get(url)
    with open(output_file, "w") as f:
        json.dump(response.json(), f)

def download_death_resources():
    """Download death-data files from the resource list."""
    input_file = "/opt/airflow/dags/data/ingestion/death_resources.json"
    output_dir = "/opt/airflow/dags/data/ingestion/"
    max_resources = 5
    
    with open(input_file, "r") as f:
        data = json.load(f)
    
    downloaded = 0
    for resource in data.get("resources", []):
        if downloaded >= max_resources:
            break
        if resource.get("format", "").lower() == "txt":
            url = resource.get("url")
            if url:
                filename = f"death_{downloaded + 1}.txt"
                output_path = os.path.join(output_dir, filename)
                response = requests.get(url)
                with open(output_path, "w") as f:
                    f.write(response.text)
                downloaded += 1

def extract_thermal_data():
    """Extract thermal plant CSV data from metadata JSON."""
    input_file = "/opt/airflow/dags/data/ingestion/thermal_plants.json"
    output_file = "/opt/airflow/dags/data/ingestion/thermal_plants_.csv"
    
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    
    with open(input_file, "r") as f:
        data = json.load(f)
    
    # Find the CSV resource URL
    csv_url = None
    for resource in data.get("resources", []):
        if resource.get("format", "").lower() == "csv":
            csv_url = resource.get("url")
            break
    
    if csv_url:
        response = requests.get(csv_url)
        with open(output_file, "w") as f:
            f.write(response.text)

def clean_nuclear_data():
    """Clean and transform nuclear plant data."""
    input_file = "/opt/airflow/dags/data/ingestion/nuclear.csv"
    output_file = "/opt/airflow/dags/data/staging/nuclear_clean_datas.csv"
    
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    
    # Read and clean the data
    df = pd.read_csv(input_file)
    # Add any necessary cleaning logic here
    df.to_csv(output_file, index=False)

def clean_thermal_data():
    """Clean and transform thermal plant data."""
    input_file = "/opt/airflow/dags/data/ingestion/thermal_plants_.csv"
    output_file = "/opt/airflow/dags/data/staging/thermal_plants_clean.csv"
    
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    
    # Read and clean the data
    df = pd.read_csv(input_file)
    # Add any necessary cleaning logic here
    df.to_csv(output_file, index=False)

def load_death_data_to_redis():
    """Load death-data files and track imports in Redis."""
    death_files = glob.glob("/opt/airflow/dags/data/ingestion/death_*.txt")
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    
    # Store raw death data
    all_data = []
    for file_path in death_files:
        with open(file_path, "r") as f:
            all_data.extend(f.readlines())
    
    r.set("death_raw", "\n".join(all_data))
    
    # Track imported files
    imported_files = [os.path.basename(f) for f in death_files]
    r.set("imported_death_files", ",".join(imported_files))

def cleanse_death_data():
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    city_file = "/opt/airflow/dags/data/ingestion/city_geo_loc.csv"
    output_file = "/opt/airflow/dags/sql/tmp/death_insert.sql"
    
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    
    # Get raw death data from Redis
    death_data = r.get("death_raw")
    
    # Read city data
    city_df = pd.read_csv(city_file)
    
    # Process death data and generate SQL
    sql_statements = []
    # Add processing logic here
    
    with open(output_file, "w") as f:
        f.write("\n".join(sql_statements))

def check_death_emptiness():
    """Decide whether death-data persistence should proceed."""
    sql_file = "/opt/airflow/dags/sql/tmp/death_insert.sql"
    
    if os.path.exists(sql_file) and os.path.getsize(sql_file) > 0:
        return "staging_pipeline.store_deaths_in_postgres"
    else:
        return "staging_pipeline.staging_end"

def generate_plant_sql():
    """Generate SQL insertion statements for plant data."""
    nuclear_file = "/opt/airflow/dags/data/staging/nuclear_clean_datas.csv"
    thermal_file = "/opt/airflow/dags/data/staging/thermal_plants_clean.csv"
    output_file = "/opt/airflow/dags/sql/tmp/plant_insert.sql"
    
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    
    # Read plant data
    nuclear_df = pd.read_csv(nuclear_file)
    thermal_df = pd.read_csv(thermal_file)
    
    # Generate SQL statements
    sql_statements = []
    # Add SQL generation logic here
    
    with open(output_file, "w") as f:
        f.write("\n".join(sql_statements))

def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    sql_file = "/opt/airflow/dags/sql/tmp/death_insert.sql"
    
    # Clean Redis
    r.delete("death_raw")
    
    # Remove SQL file
    if os.path.exists(sql_file):
        os.remove(sql_file)

with DAG(
    dag_id="M4TTRX__data-eng-project__global_dag",
    dag_display_name="global_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["government_data", "etl"],
) as dag:
    
    start_global = BashOperator(
        task_id="start_global",
        bash_command="echo 'Starting global pipeline'",
    )
    
    with TaskGroup("ingestion_pipeline") as ingestion_pipeline:
        ingestion_start = BashOperator(
            task_id="start",
            bash_command="echo 'Starting ingestion pipeline'",
        )
        
        get_city_code_geo = BashOperator(
            task_id="get_city_code_geo",
            bash_command="curl -o /opt/airflow/dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv",
        )
        
        get_nuclear_json = BashOperator(
            task_id="get_nuclear_json",
            bash_command="curl -o /opt/airflow/dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/",
        )
        
        get_nuclear_data = PythonOperator(
            task_id="get_nuclear_data",
            python_callable=extract_nuclear_data,
        )
        
        get_death_resource_list = PythonOperator(
            task_id="get_death_resource_list",
            python_callable=fetch_death_resource_list,
        )
        
        get_death_resources = PythonOperator(
            task_id="get_death_resources",
            python_callable=download_death_resources,
        )
        
        get_thermal_json = BashOperator(
            task_id="get_thermal_json",
            bash_command="curl -o /opt/airflow/dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/",
        )
        
        get_thermal_data = PythonOperator(
            task_id="get_thermal_data",
            python_callable=extract_thermal_data,
        )
        
        ingestion_end = BashOperator(
            task_id="end",
            bash_command="echo 'Ending ingestion pipeline'",
        )
        
        # Set dependencies within ingestion pipeline
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data
        get_death_resource_list >> get_death_resources
        get_thermal_json >> get_thermal_data
        [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end
    
    with TaskGroup("staging_pipeline") as staging_pipeline:
        staging_start = BashOperator(
            task_id="start",
            bash_command="echo 'Starting staging pipeline'",
        )
        
        import_nuclear_clean_data = PythonOperator(
            task_id="import_nuclear_clean_data",
            python_callable=clean_nuclear_data,
        )
        
        import_thermal_clean_data = PythonOperator(
            task_id="import_thermal_clean_data",
            python_callable=clean_thermal_data,
        )
        
        create_power_plants_table = PostgresOperator(
            task_id="create_power_plants_table",
            postgres_conn_id="postgres_default",
            sql="sql/create_power_plant_table.sql",
        )
        
        create_death_table = PostgresOperator(
            task_id="create_death_table",
            postgres_conn_id="postgres_default",
            sql="sql/create_death_table.sql",
        )
        
        load_data_from_ingestion = PythonOperator(
            task_id="load_data_from_ingestion",
            python_callable=load_death_data_to_redis,
        )
        
        cleanse_death_data = PythonOperator(
            task_id="cleanse_death_data",
            python_callable=cleanse_death_data,
        )
        
        death_emptiness_check = BranchPythonOperator(
            task_id="death_emptiness_check",
            python_callable=check_death_emptiness,
        )
        
        store_deaths_in_postgres = PostgresOperator(
            task_id="store_deaths_in_postgres",
            postgres_conn_id="postgres_default",
            sql="sql/tmp/death_insert.sql",
        )
        
        clean_tmp_death_files = PythonOperator(
            task_id="clean_tmp_death_files",
            python_callable=clean_tmp_death_files,
        )
        
        create_plant_persist_sql_query = PythonOperator(
            task_id="create_plant_persist_sql_query",
            python_callable=generate_plant_sql,
        )
        
        store_plants_in_postgres = PostgresOperator(
            task_id="store_plants_in_postgres",
            postgres_conn_id="postgres_default",
            sql="sql/tmp/plant_insert.sql",
        )
        
        staging_end = BashOperator(
            task_id="staging_end",
            bash_command="echo 'Ending staging pipeline'",
        )
        
        # Set dependencies within staging pipeline
        staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
        import_nuclear_clean_data >> import_thermal_clean_data
        import_thermal_clean_data >> create_power_plants_table
        create_power_plants_table >> create_plant_persist_sql_query
        create_plant_persist_sql_query >> store_plants_in_postgres
        store_plants_in_postgres >> staging_end
        
        create_death_table >> load_data_from_ingestion
        load_data_from_ingestion >> cleanse_death_data
        cleanse_death_data >> death_emptiness_check
        death_emptiness_check >> [staging_end, store_deaths_in_postgres]
        store_deaths_in_postgres >> clean_tmp_death_files
        clean_tmp_death_files >> staging_end
    
    end_global = BashOperator(
        task_id="end_global",
        bash_command="echo 'Ending global pipeline'",
    )
    
    # Set top-level dependencies
    start_global >> ingestion_pipeline >> staging_pipeline >> end_global