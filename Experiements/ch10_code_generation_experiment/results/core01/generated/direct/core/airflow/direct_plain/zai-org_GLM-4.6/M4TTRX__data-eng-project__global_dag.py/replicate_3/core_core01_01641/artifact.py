import os
import json
import requests
import pandas as pd
from pathlib import Path
from datetime import datetime, timedelta
from airflow.decorators import task
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.postgres_operator import PostgresOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup
from airflow.models.dag import DAG
from airflow.providers.redis.hooks.redis import RedisHook

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

dag = DAG(
    'global_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['government_data', 'etl'],
)

# Base directories
BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / 'data'
INGESTION_DIR = DATA_DIR / 'ingestion'
STAGING_DIR = DATA_DIR / 'staging'
SQL_DIR = BASE_DIR / 'sql'
SQL_TMP_DIR = SQL_DIR / 'tmp'

# Create directories if they don't exist
for dir_path in [DATA_DIR, INGESTION_DIR, STAGING_DIR, SQL_DIR, SQL_TMP_DIR]:
    dir_path.mkdir(parents=True, exist_ok=True)

# Python callable functions
def extract_nuclear_data(**context):
    """Extract nuclear plant CSV data from metadata JSON."""
    json_file = INGESTION_DIR / 'nuclear_plants.json'
    with open(json_file, 'r') as f:
        data = json.load(f)
    
    # Find the CSV URL in the resources
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if csv_url:
        response = requests.get(csv_url)
        output_file = INGESTION_DIR / 'nuclear.csv'
        with open(output_file, 'wb') as f:
            f.write(response.content)
    else:
        raise Exception("CSV URL not found in nuclear plants metadata")

def fetch_death_resource_list(**context):
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    response = requests.get(url)
    data = response.json()
    
    output_file = INGESTION_DIR / 'death_resources.json'
    with open(output_file, 'w') as f:
        json.dump(data, f, indent=2)

def download_death_resources(**context):
    """Download death-data files from the resource list."""
    json_file = INGESTION_DIR / 'death_resources.json'
    with open(json_file, 'r') as f:
        data = json.load(f)
    
    max_resources = 5
    downloaded_files = []
    
    for i, resource in enumerate(data.get('resources', [])[:max_resources]):
        if resource.get('format', '').lower() == 'txt':
            url = resource.get('url')
            if url:
                response = requests.get(url)
                filename = f"death_{i+1}.txt"
                output_file = INGESTION_DIR / filename
                with open(output_file, 'wb') as f:
                    f.write(response.content)
                downloaded_files.append(str(output_file))
    
    return downloaded_files

def extract_thermal_data(**context):
    """Extract thermal plant CSV data from metadata JSON."""
    json_file = INGESTION_DIR / 'thermal_plants.json'
    with open(json_file, 'r') as f:
        data = json.load(f)
    
    # Find the CSV URL in the resources
    csv_url = None
    for resource in data.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if csv_url:
        response = requests.get(csv_url)
        output_file = INGESTION_DIR / 'thermal_plants_.csv'
        with open(output_file, 'wb') as f:
            f.write(response.content)
    else:
        raise Exception("CSV URL not found in thermal plants metadata")

def clean_nuclear_data(**context):
    """Clean and transform nuclear plant data."""
    input_file = INGESTION_DIR / 'nuclear.csv'
    output_file = STAGING_DIR / 'nuclear_clean_datas.csv'
    
    # Read and clean the data
    df = pd.read_csv(input_file)
    # Add cleaning logic here as needed
    df.to_csv(output_file, index=False)

def clean_thermal_data(**context):
    """Clean and transform thermal plant data."""
    input_file = INGESTION_DIR / 'thermal_plants_.csv'
    output_file = STAGING_DIR / 'thermal_plants_clean.csv'
    
    # Read and clean the data
    df = pd.read_csv(input_file)
    # Add cleaning logic here as needed
    df.to_csv(output_file, index=False)

def load_death_data_to_redis(**context):
    """Load death-data files and track imports in Redis."""
    redis_hook = RedisHook(redis_conn_id='redis_default')
    client = redis_hook.get_conn()
    
    # Find all death_*.txt files
    death_files = list(INGESTION_DIR.glob('death_*.txt'))
    
    # Store file paths in Redis
    client.delete('death_raw')
    client.delete('imported_death_files')
    
    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
            client.lpush('death_raw', content)
    
    client.lpush('imported_death_files', *[str(f) for f in death_files])

def cleanse_death_data(**context):
    """Process raw death data and generate SQL insertion statements."""
    redis_hook = RedisHook(redis_conn_id='redis_default')
    client = redis_hook.get_conn()
    
    # Get city geo data
    city_geo_file = INGESTION_DIR / 'city_geo_loc.csv'
    city_df = pd.read_csv(city_geo_file)
    
    # Get death data from Redis
    death_data_list = client.lrange('death_raw', 0, -1)
    
    # Process death data and generate SQL
    sql_statements = []
    for data in death_data_list:
        # Add cleansing logic here
        sql_statements.append(f"INSERT INTO deaths (data) VALUES ('{data.decode('utf-8')}');")
    
    # Write SQL to file
    sql_file = SQL_TMP_DIR / 'death_insert.sql'
    with open(sql_file, 'w') as f:
        f.write('\n'.join(sql_statements))

def check_death_emptiness(**context):
    """Decide whether death-data persistence should proceed."""
    sql_file = SQL_TMP_DIR / 'death_insert.sql'
    
    if sql_file.exists() and sql_file.stat().st_size > 0:
        return 'store_deaths_in_postgres'
    else:
        return 'staging_end'

def clean_tmp_death_files(**context):
    """Clean temporary death-data artifacts."""
    redis_hook = RedisHook(redis_conn_id='redis_default')
    client = redis_hook.get_conn()
    
    # Clean Redis
    client.delete('death_raw')
    
    # Clean SQL file
    sql_file = SQL_TMP_DIR / 'death_insert.sql'
    if sql_file.exists():
        sql_file.unlink()

def create_plant_sql(**context):
    """Generate SQL insertion statements for plant data."""
    nuclear_file = STAGING_DIR / 'nuclear_clean_datas.csv'
    thermal_file = STAGING_DIR / 'thermal_plants_clean.csv'
    
    sql_statements = []
    
    # Process nuclear data
    if nuclear_file.exists():
        df = pd.read_csv(nuclear_file)
        for _, row in df.iterrows():
            sql_statements.append(f"INSERT INTO power_plants (type, data) VALUES ('nuclear', '{row.to_json()}');")
    
    # Process thermal data
    if thermal_file.exists():
        df = pd.read_csv(thermal_file)
        for _, row in df.iterrows():
            sql_statements.append(f"INSERT INTO power_plants (type, data) VALUES ('thermal', '{row.to_json()}');")
    
    # Write SQL to file
    sql_file = SQL_TMP_DIR / 'plant_insert.sql'
    with open(sql_file, 'w') as f:
        f.write('\n'.join(sql_statements))

# Top-level tasks
start_global = DummyOperator(task_id='start_global', dag=dag)
end_global = DummyOperator(task_id='end_global', dag=dag)

# Ingestion pipeline
with TaskGroup('ingestion_pipeline', dag=dag) as ingestion_pipeline:
    ingestion_start = DummyOperator(task_id='start')
    ingestion_end = DummyOperator(task_id='end')
    
    get_city_code_geo = BashOperator(
        task_id='get_city_code_geo',
        bash_command=f'curl -o {INGESTION_DIR}/city_geo_loc.csv "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"',
        dag=dag,
    )
    
    get_nuclear_json = BashOperator(
        task_id='get_nuclear_json',
        bash_command=f'curl -o {INGESTION_DIR}/nuclear_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"',
        dag=dag,
    )
    
    get_nuclear_data = PythonOperator(
        task_id='get_nuclear_data',
        python_callable=extract_nuclear_data,
        dag=dag,
    )
    
    get_death_resource_list = PythonOperator(
        task_id='get_death_resource_list',
        python_callable=fetch_death_resource_list,
        dag=dag,
    )
    
    get_death_resources = PythonOperator(
        task_id='get_death_resources',
        python_callable=download_death_resources,
        dag=dag,
    )
    
    get_thermal_json = BashOperator(
        task_id='get_thermal_json',
        bash_command=f'curl -o {INGESTION_DIR}/thermal_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"',
        dag=dag,
    )
    
    get_thermal_data = PythonOperator(
        task_id='get_thermal_data',
        python_callable=extract_thermal_data,
        dag=dag,
    )
    
    # Set dependencies within ingestion pipeline
    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
    get_nuclear_json >> get_nuclear_data
    get_death_resource_list >> get_death_resources
    get_thermal_json >> get_thermal_data
    [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end

# Staging pipeline
with TaskGroup('staging_pipeline', dag=dag) as staging_pipeline:
    staging_start = DummyOperator(task_id='start')
    staging_end = DummyOperator(task_id='staging_end')
    
    import_nuclear_clean_data = PythonOperator(
        task_id='import_nuclear_clean_data',
        python_callable=clean_nuclear_data,
        dag=dag,
    )
    
    import_thermal_clean_data = PythonOperator(
        task_id='import_thermal_clean_data',
        python_callable=clean_thermal_data,
        dag=dag,
    )
    
    create_power_plants_table = PostgresOperator(
        task_id='create_power_plants_table',
        postgres_conn_id='postgres_default',
        sql=f"""
        CREATE TABLE IF NOT EXISTS power_plants (
            id SERIAL PRIMARY KEY,
            type VARCHAR(50),
            data JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """,
        dag=dag,
    )
    
    create_death_table = PostgresOperator(
        task_id='create_death_table',
        postgres_conn_id='postgres_default',
        sql=f"""
        CREATE TABLE IF NOT EXISTS deaths (
            id SERIAL PRIMARY KEY,
            data TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """,
        dag=dag,
    )
    
    load_data_from_ingestion = PythonOperator(
        task_id='load_data_from_ingestion',
        python_callable=load_death_data_to_redis,
        dag=dag,
    )
    
    cleanse_death_data = PythonOperator(
        task_id='cleanse_death_data',
        python_callable=cleanse_death_data,
        dag=dag,
    )
    
    death_emptiness_check = BranchPythonOperator(
        task_id='death_emptiness_check',
        python_callable=check_death_emptiness,
        dag=dag,
    )
    
    store_deaths_in_postgres = PostgresOperator(
        task_id='store_deaths_in_postgres',
        postgres_conn_id='postgres_default',
        sql=f"{{{{ ti.xcom_pull(task_ids='staging_pipeline.cleanse_death_data') }}}}",
        dag=dag,
    )
    
    clean_tmp_death_files = PythonOperator(
        task_id='clean_tmp_death_files',
        python_callable=clean_tmp_death_files,
        dag=dag,
    )
    
    create_plant_persist_sql_query = PythonOperator(
        task_id='create_plant_persist_sql_query',
        python_callable=create_plant_sql,
        dag=dag,
    )
    
    store_plants_in_postgres = PostgresOperator(
        task_id='store_plants_in_postgres',
        postgres_conn_id='postgres_default',
        sql=f"{{{{ ti.xcom_pull(task_ids='staging_pipeline.create_plant_persist_sql_query') }}}}",
        dag=dag,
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
    death_emptiness_check >> [store_deaths_in_postgres, staging_end]
    store_deaths_in_postgres >> clean_tmp_death_files
    clean_tmp_death_files >> staging_end

# Set top-level dependencies
start_global >> ingestion_pipeline
ingestion_pipeline >> staging_pipeline
staging_pipeline >> end_global