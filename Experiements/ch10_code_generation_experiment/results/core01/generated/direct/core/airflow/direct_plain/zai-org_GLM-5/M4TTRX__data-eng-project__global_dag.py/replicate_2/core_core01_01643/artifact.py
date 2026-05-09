"""
Government Data Integration Pipeline
Pipeline ID: M4TTRX__data-eng-project__global_dag.py
"""

from datetime import datetime, timedelta
import json
import os
import csv
import requests

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.redis.hooks.redis import RedisHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.task_group import TaskGroup

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# Constants
DATA_DIR = 'dags/data'
INGESTION_DIR = os.path.join(DATA_DIR, 'ingestion')
STAGING_DIR = os.path.join(DATA_DIR, 'staging')
SQL_DIR = 'dags/sql'
SQL_TMP_DIR = os.path.join(SQL_DIR, 'tmp')

# URLs
CITY_GEO_URL = 'https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv'
NUCLEAR_DATASET_URL = 'https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/'
THERMAL_DATASET_URL = 'https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/'
DEATH_DATASET_URL = 'https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5'


def ensure_directories():
    """Ensure required directories exist."""
    os.makedirs(INGESTION_DIR, exist_ok=True)
    os.makedirs(STAGING_DIR, exist_ok=True)
    os.makedirs(SQL_TMP_DIR, exist_ok=True)


def get_nuclear_data(**context):
    """Extract nuclear plant CSV data from metadata JSON."""
    ensure_directories()
    input_path = os.path.join(INGESTION_DIR, 'nuclear_plants.json')
    output_path = os.path.join(INGESTION_DIR, 'nuclear.csv')

    with open(input_path, 'r', encoding='utf-8') as f:
        data = json.load(f)

    resources = data.get('resources', [])
    csv_resource = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv':
            csv_resource = resource
            break

    if csv_resource:
        url = csv_resource.get('url')
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(response.text)
    else:
        raise ValueError("No CSV resource found in nuclear dataset")


def get_death_resource_list(**context):
    """Fetch the list of death-data resources."""
    ensure_directories()
    output_path = os.path.join(INGESTION_DIR, 'death_resources.json')

    response = requests.get(DEATH_DATASET_URL, timeout=60)
    response.raise_for_status()

    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(response.json(), f)


def get_death_resources(**context):
    """Download death-data files from the resource list."""
    ensure_directories()
    input_path = os.path.join(INGESTION_DIR, 'death_resources.json')
    max_resources = 5

    with open(input_path, 'r', encoding='utf-8') as f:
        data = json.load(f)

    resources = data.get('resources', [])[:max_resources]

    for i, resource in enumerate(resources):
        url = resource.get('url')
        if url:
            response = requests.get(url, timeout=120)
            response.raise_for_status()
            output_path = os.path.join(INGESTION_DIR, f'death_{i}.txt')
            with open(output_path, 'w', encoding='utf-8') as f:
                f.write(response.text)


def get_thermal_data(**context):
    """Extract thermal plant CSV data from metadata JSON."""
    ensure_directories()
    input_path = os.path.join(INGESTION_DIR, 'thermal_plants.json')
    output_path = os.path.join(INGESTION_DIR, 'thermal_plants_.csv')

    with open(input_path, 'r', encoding='utf-8') as f:
        data = json.load(f)

    resources = data.get('resources', [])
    csv_resource = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv':
            csv_resource = resource
            break

    if csv_resource:
        url = csv_resource.get('url')
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(response.text)
    else:
        raise ValueError("No CSV resource found in thermal dataset")


def import_nuclear_clean_data(**context):
    """Clean and transform nuclear plant data."""
    ensure_directories()
    input_path = os.path.join(INGESTION_DIR, 'nuclear.csv')
    output_path = os.path.join(STAGING_DIR, 'nuclear_clean_datas.csv')

    cleaned_rows = []
    with open(input_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f, delimiter=';')
        for row in reader:
            cleaned_row = {k: v.strip() if v else '' for k, v in row.items()}
            cleaned_rows.append(cleaned_row)

    if cleaned_rows:
        with open(output_path, 'w', encoding='utf-8', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=cleaned_rows[0].keys())
            writer.writeheader()
            writer.writerows(cleaned_rows)


def import_thermal_clean_data(**context):
    """Clean and transform thermal plant data."""
    ensure_directories()
    input_path = os.path.join(INGESTION_DIR, 'thermal_plants_.csv')
    output_path = os.path.join(STAGING_DIR, 'thermal_plants_clean.csv')

    cleaned_rows = []
    with open(input_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f, delimiter=';')
        for row in reader:
            cleaned_row = {k: v.strip() if v else '' for k, v in row.items()}
            cleaned_rows.append(cleaned_row)

    if cleaned_rows:
        with open(output_path, 'w', encoding='utf-8', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=cleaned_rows[0].keys())
            writer.writeheader()
            writer.writerows(cleaned_rows)


def load_data_from_ingestion(**context):
    """Load death-data files and track imports in Redis."""
    ensure_directories()

    redis_hook = RedisHook(redis_conn_id='redis_default')
    redis_client = redis_hook.get_conn()

    death_files = [f for f in os.listdir(INGESTION_DIR)
                   if f.startswith('death_') and f.endswith('.txt')]

    imported_files = []
    for death_file in death_files:
        file_path = os.path.join(INGESTION_DIR, death_file)
        with open(file_path, 'r', encoding='utf-8') as f:
            content = f.read()

        redis_client.rpush('death_raw', content)
        imported_files.append(death_file)

    redis_client.set('imported_death_files', json.dumps(imported_files))


def cleanse_death_data(**context):
    """Process raw death data and generate SQL insertion statements."""
    ensure_directories()

    redis_hook = RedisHook(redis_conn_id='redis_default')
    redis_client = redis_hook.get_conn()

    death_records = redis_client.lrange('death_raw', 0, -1)

    city_geo_path = os.path.join(INGESTION_DIR, 'city_geo_loc.csv')
    city_lookup = {}
    if os.path.exists(city_geo_path):
        with open(city_geo_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_lookup[row.get('insee_code', '')] = row

    sql_statements = []
    for record in death_records:
        record_str = record.decode('utf-8') if isinstance(record, bytes) else record
        sql_statements.append(f"-- Death record processed: {record_str[:100]}...")

    output_path = os.path.join(SQL_TMP_DIR, 'death_insert.sql')
    with open(output_path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(sql_statements))


def death_emptiness_check(**context):
    """Decide whether death-data persistence should proceed."""
    sql_path = os.path.join(SQL_TMP_DIR, 'death_insert.sql')

    if not os.path.exists(sql_path):
        return 'staging_pipeline.staging_end'

    with open(sql_path, 'r', encoding='utf-8') as f:
        content = f.read().strip()

    if not content:
        return 'staging_pipeline.staging_end'

    return 'staging_pipeline.store_deaths_in_postgres'


def clean_tmp_death_files(**context):
    """Clean temporary death-data artifacts."""
    redis_hook = RedisHook(redis_conn_id='redis_default')
    redis_client = redis_hook.get_conn()

    redis_client.delete('death_raw')
    redis_client.delete('imported_death_files')

    sql_path = os.path.join(SQL_TMP_DIR, 'death_insert.sql')
    if os.path.exists(sql_path):
        os.remove(sql_path)


def create_plant_persist_sql_query(**context):
    """Generate SQL insertion statements for plant data."""
    ensure_directories()

    nuclear_path = os.path.join(STAGING_DIR, 'nuclear_clean_datas.csv')
    thermal_path = os.path.join(STAGING_DIR, 'thermal_plants_clean.csv')
    output_path = os.path.join(SQL_TMP_DIR, 'plant_insert.sql')

    sql_statements = []

    if os.path.exists(nuclear_path):
        with open(nuclear_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                columns = ', '.join(row.keys())
                values = ', '.join([
                    f"'{v.replace(chr(39), chr(39) + chr(39))}'" if v else 'NULL'
                    for v in row.values()
                ])
                sql_statements.append(f"INSERT INTO power_plants ({columns}) VALUES ({values});")

    if os.path.exists(thermal_path):
        with open(thermal_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                columns = ', '.join(row.keys())
                values = ', '.join([
                    f"'{v.replace(chr(39), chr(39) + chr(39))}'" if v else 'NULL'
                    for v in row.values()
                ])
                sql_statements.append(f"INSERT INTO power_plants ({columns}) VALUES ({values});")

    with open(output_path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(sql_statements))


def store_plants_in_postgres(**context):
    """Insert plant data into PostgreSQL."""
    sql_path = os.path.join(SQL_TMP_DIR, 'plant_insert.sql')

    if not os.path.exists(sql_path):
        return

    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')

    with open(sql_path, 'r', encoding='utf-8') as f:
        sql_content = f.read()

    statements = [s.strip() for s in sql_content.split(';') if s.strip()]
    for statement in statements:
        if statement:
            postgres_hook.run(statement)


def store_deaths_in_postgres(**context):
    """Insert death data into PostgreSQL."""
    sql_path = os.path.join(SQL_TMP_DIR, 'death_insert.sql')

    if not os.path.exists(sql_path):
        return

    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')

    with open(sql_path, 'r', encoding='utf-8') as f:
        sql_content = f.read()

    statements = [s.strip() for s in sql_content.split(';') if s.strip()]
    for statement in statements:
        if statement:
            postgres_hook.run(statement)


with DAG(
    dag_id='global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading.',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=['government_data', 'etl', 'batch'],
) as dag:

    start_global = EmptyOperator(task_id='start_global')
    end_global = EmptyOperator(task_id='end_global')

    with TaskGroup(group_id='ingestion_pipeline') as ingestion_pipeline:
        ingestion_start = EmptyOperator(task_id='start')
        ingestion_end = EmptyOperator(task_id='end')

        get_city_code_geo = BashOperator(
            task_id='get_city_code_geo',
            bash_command=f'curl -s "{CITY_GEO_URL}" -o {os.path.join(INGESTION_DIR, "city_geo_loc.csv")}',
        )

        get_nuclear_json = BashOperator(
            task_id='get_nuclear_json',
            bash_command=f'curl -s "{NUCLEAR_DATASET_URL}" -o {os.path.join(INGESTION_DIR, "nuclear_plants.json")}',
        )

        get_nuclear_data = PythonOperator(
            task_id='get_nuclear_data',
            python_callable=get_nuclear_data,
        )

        get_death_resource_list = PythonOperator(
            task_id='get_death_resource_list',
            python_callable=get_death_resource_list,
        )

        get_death_resources = PythonOperator(
            task_id='get_death_resources',
            python_callable=get_death_resources,
        )

        get_thermal_json = BashOperator(
            task_id='get_thermal_json',
            bash_command=f'curl -s "{THERMAL_DATASET_URL}" -o {os.path.join(INGESTION_DIR, "thermal_plants.json")}',
        )

        get_thermal_data = PythonOperator(
            task_id='get_thermal_data',
            python_callable=get_thermal_data,
        )

        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data
        get_death_resource_list >> get_death_resources
        get_thermal_json >> get_thermal_data
        [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end

    with TaskGroup(group_id='staging_pipeline') as staging_pipeline:
        staging_start = EmptyOperator(task_id='start')
        staging_end = EmptyOperator(task_id='staging_end', trigger_rule='none_failed_min_one_success')

        import_nuclear_clean_data = PythonOperator(
            task_id='import_nuclear_clean_data',
            python_callable=import_nuclear_clean_data,
        )

        import_thermal_clean_data = PythonOperator(
            task_id='import_thermal_clean_data',
            python_callable=import_thermal_clean_data,
        )

        create_power_plants_table = PostgresOperator(
            task_id='create_power_plants_table',
            postgres_conn_id='postgres_default',
            sql='dags/sql/create_power_plant_table.sql',
        )

        create_death_table = PostgresOperator(
            task_id='create_death_table',
            postgres_conn_id='postgres_default',
            sql='dags/sql/create_death_table.sql',
        )

        load_data_from_ingestion = PythonOperator(
            task_id='load_data_from_ingestion',
            python_callable=load_data_from_ingestion,
        )

        cleanse_death_data = PythonOperator(
            task_id='cleanse_death_data',
            python_callable=cleanse_death_data,
        )

        death_emptiness_check = BranchPythonOperator(
            task_id='death_emptiness_check',
            python_callable=death_emptiness_check,
        )

        store_deaths_in_postgres = PythonOperator(
            task_id='store_deaths_in_postgres',
            python_callable=store_deaths_in_postgres,
        )

        clean_tmp_death_files = PythonOperator(
            task_id='clean_tmp_death_files',
            python_callable=clean_tmp_death_files,
        )

        create_plant_persist_sql_query = PythonOperator(
            task_id='create_plant_persist_sql_query',
            python_callable=create_plant_persist_sql_query,
        )

        store_plants_in_postgres = PythonOperator(
            task_id='store_plants_in_postgres',
            python_callable=store_plants_in_postgres,
        )

        staging_start >> [import_nuclear_clean_data, import_thermal_clean_data,
                          create_power_plants_table, create_death_table]

        create_death_table >> load_data_from_ingestion >> cleanse_death_data >> death_emptiness_check
        death_emptiness_check >> [staging_end, store_deaths_in_postgres]
        store_deaths_in_postgres >> clean_tmp_death_files >> staging_end

        import_nuclear_clean_data >> import_thermal_clean_data >> create_power_plants_table
        create_power_plants_table >> create_plant_persist_sql_query >> store_plants_in_postgres >> staging_end

    start_global >> ingestion_pipeline >> staging_pipeline >> end_global