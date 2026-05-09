import os
import json
import requests
import redis
from datetime import timedelta, datetime
from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.dummy import DummyOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup

# Define the DAG directory
DAG_DIR = os.path.dirname(os.path.abspath(__file__))

# Python callable functions for ingestion_pipeline
def get_nuclear_data():
    nuclear_json_path = os.path.join(DAG_DIR, 'data', 'ingestion', 'nuclear_plants.json')
    with open(nuclear_json_path, 'r') as f:
        data = json.load(f)
    # Find the CSV resource
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format') == 'csv' or resource['url'].endswith('.csv'):
            csv_url = resource['url']
            break
    if not csv_url:
        raise ValueError("No CSV resource found in nuclear_plants.json")
    response = requests.get(csv_url)
    response.raise_for_status()
    output_path = os.path.join(DAG_DIR, 'data', 'ingestion', 'nuclear.csv')
    with open(output_path, 'wb') as f:
        f.write(response.content)

def get_death_resource_list():
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()
    output_path = os.path.join(DAG_DIR, 'data', 'ingestion', 'death_resources.json')
    with open(output_path, 'w') as f:
        json.dump(data, f)

def get_death_resources(max_resource=5):
    death_resources_path = os.path.join(DAG_DIR, 'data', 'ingestion', 'death_resources.json')
    with open(death_resources_path, 'r') as f:
        data = json.load(f)
    resources = data.get('resources', [])[:max_resource]
    for resource in resources:
        if resource.get('format') == 'txt' or resource['url'].endswith('.txt'):
            response = requests.get(resource['url'])
            response.raise_for_status()
            # Use the resource id or title for the filename
            filename = f"death_{resource['id']}.txt"
            output_path = os.path.join(DAG_DIR, 'data', 'ingestion', filename)
            with open(output_path, 'wb') as f:
                f.write(response.content)

def get_thermal_data():
    thermal_json_path = os.path.join(DAG_DIR, 'data', 'ingestion', 'thermal_plants.json')
    with open(thermal_json_path, 'r') as f:
        data = json.load(f)
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format') == 'csv' or resource['url'].endswith('.csv'):
            csv_url = resource['url']
            break
    if not csv_url:
        raise ValueError("No CSV resource found in thermal_plants.json")
    response = requests.get(csv_url)
    response.raise_for_status()
    output_path = os.path.join(DAG_DIR, 'data', 'ingestion', 'thermal_plants_.csv')
    with open(output_path, 'wb') as f:
        f.write(response.content)

# Python callable functions for staging_pipeline
def import_nuclear_clean_data():
    input_path = os.path.join(DAG_DIR, 'data', 'ingestion', 'nuclear.csv')
    output_path = os.path.join(DAG_DIR, 'data', 'staging', 'nuclear_clean_datas.csv')
    # Create staging directory if not exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    # Placeholder: copy the file (in reality, clean the data)
    with open(input_path, 'r') as f_in, open(output_path, 'w') as f_out:
        f_out.write(f_in.read())

def import_thermal_clean_data():
    input_path = os.path.join(DAG_DIR, 'data', 'ingestion', 'thermal_plants_.csv')
    output_path = os.path.join(DAG_DIR, 'data', 'staging', 'thermal_plants_clean.csv')
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_path, 'r') as f_in, open(output_path, 'w') as f_out:
        f_out.write(f_in.read())

def load_data_from_ingestion():
    import glob
    # Connect to Redis
    r = redis.Redis(host='redis', port=6379, db=0)
    # Find all death_*.txt files
    pattern = os.path.join(DAG_DIR, 'data', 'ingestion', 'death_*.txt')
    files = glob.glob(pattern)
    for file in files:
        with open(file, 'r') as f:
            for line in f:
                r.sadd('death_raw', line.strip())
        r.sadd('imported_death_files', file)

def cleanse_death_data():
    city_geo_path = os.path.join(DAG_DIR, 'data', 'ingestion', 'city_geo_loc.csv')
    output_sql_path = os.path.join(DAG_DIR, 'sql', 'tmp', 'death_insert.sql')
    os.makedirs(os.path.dirname(output_sql_path), exist_ok=True)
    # Connect to Redis
    r = redis.Redis(host='redis', port=6379, db=0)
    # Get all lines from death_raw
    death_lines = r.smembers('death_raw')
    # Placeholder: generate a simple INSERT for each line
    with open(output_sql_path, 'w') as f:
        for line in death_lines:
            # Assume the line is a comma-separated string that matches the deaths table
            f.write(f"INSERT INTO deaths VALUES ({line.decode('utf-8')});\n")

def death_emptiness_check():
    sql_file_path = os.path.join(DAG_DIR, 'sql', 'tmp', 'death_insert.sql')
    if not os.path.exists(sql_file_path):
        return 'staging_end'
    with open(sql_file_path, 'r') as f:
        content = f.read().strip()
    if content == '':
        return 'staging_end'
    else:
        return 'store_deaths_in_postgres'

def clean_tmp_death_files():
    # Connect to Redis
    r = redis.Redis(host='redis', port=6379, db=0)
    # Delete Redis keys
    r.delete('death_raw', 'imported_death_files')
    # Delete the SQL file
    sql_file_path = os.path.join(DAG_DIR, 'sql', 'tmp', 'death_insert.sql')
    if os.path.exists(sql_file_path):
        os.remove(sql_file_path)

def create_plant_persist_sql_query():
    nuclear_clean_path = os.path.join(DAG_DIR, 'data', 'staging', 'nuclear_clean_datas.csv')
    thermal_clean_path = os.path.join(DAG_DIR, 'data', 'staging', 'thermal_plants_clean.csv')
    output_sql_path = os.path.join(DAG_DIR, 'sql', 'tmp', 'plant_insert.sql')
    os.makedirs(os.path.dirname(output_sql_path), exist_ok=True)
    # Placeholder: generate INSERT statements for both files
    with open(output_sql_path, 'w') as f:
        for file_path in [nuclear_clean_path, thermal_clean_path]:
            if os.path.exists(file_path):
                with open(file_path, 'r') as data_file:
                    for line in data_file:
                        f.write(f"INSERT INTO power_plants VALUES ({line.strip()});\n")

# Default arguments
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# DAG definition
with DAG(
    'M4TTRX__data-eng-project__global_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=days_ago(1),
    tags=['government_data'],
) as dag:

    # Top-level start and end
    start_global = DummyOperator(task_id='start_global')
    end_global = DummyOperator(task_id='end_global')

    # TaskGroup for ingestion_pipeline
    with TaskGroup('ingestion_pipeline') as ingestion_pipeline:
        ingestion_start = DummyOperator(task_id='start')
        ingestion_end = DummyOperator(task_id='end')

        # Download city geo data
        get_city_code_geo = BashOperator(
            task_id='get_city_code_geo',
            bash_command='mkdir -p /opt/airflow/dags/data/ingestion && curl -f -s -o /opt/airflow/dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv'
        )

        # Download nuclear metadata
        get_nuclear_json = BashOperator(
            task_id='get_nuclear_json',
            bash_command='mkdir -p /opt/airflow/dags/data/ingestion && curl -f -s -o /opt/airflow/dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/'
        )

        # Extract nuclear CSV
        get_nuclear_data = PythonOperator(
            task_id='get_nuclear_data',
            python_callable=get_nuclear_data,
        )

        # Fetch death resource list
        get_death_resource_list = PythonOperator(
            task_id='get_death_resource_list',
            python_callable=get_death_resource_list,
        )

        # Download death resources
        get_death_resources = PythonOperator(
            task_id='get_death_resources',
            python_callable=get_death_resources,
            op_kwargs={'max_resource': 5},
        )

        # Download thermal metadata
        get_thermal_json = BashOperator(
            task_id='get_thermal_json',
            bash_command='mkdir -p /opt/airflow/dags/data/ingestion && curl -f -s -o /opt/airflow/dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/'
        )

        # Extract thermal CSV
        get_thermal_data = PythonOperator(
            task_id='get_thermal_data',
            python_callable=get_thermal_data,
        )

        # Set dependencies within ingestion_pipeline
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data >> ingestion_end
        get_death_resource_list >> get_death_resources >> ingestion_end
        get_thermal_json >> get_thermal_data >> ingestion_end
        get_city_code_geo >> ingestion_end

    # TaskGroup for staging_pipeline
    with TaskGroup('staging_pipeline') as staging_pipeline:
        staging_start = DummyOperator(task_id='start')