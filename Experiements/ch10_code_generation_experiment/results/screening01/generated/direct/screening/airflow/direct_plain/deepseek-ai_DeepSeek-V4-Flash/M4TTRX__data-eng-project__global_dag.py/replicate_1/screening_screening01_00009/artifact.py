"""
Government Data Integration Pipeline

Processes French government death-record and power-plant data through ingestion,
cleansing, SQL generation, and PostgreSQL loading.
"""

from datetime import datetime, timedelta
from pathlib import Path
import json
import csv
import io
import os
import shutil
from typing import Dict, Any

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.redis.hooks.redis import RedisHook
from airflow.utils.trigger_rule import TriggerRule

# Default arguments
default_args = {
    'owner': 'government_data',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# Base paths
DAGS_DIR = Path(__file__).parent
DATA_DIR = DAGS_DIR / 'data'
INGESTION_DIR = DATA_DIR / 'ingestion'
STAGING_DIR = DATA_DIR / 'staging'
SQL_DIR = DAGS_DIR / 'sql'
TMP_SQL_DIR = SQL_DIR / 'tmp'

# Ensure directories exist
for dir_path in [INGESTION_DIR, STAGING_DIR, TMP_SQL_DIR]:
    dir_path.mkdir(parents=True, exist_ok=True)


def _get_nuclear_data(**context: Dict[str, Any]) -> None:
    """Extract nuclear plant CSV data from metadata JSON."""
    json_path = INGESTION_DIR / 'nuclear_plants.json'
    csv_path = INGESTION_DIR / 'nuclear.csv'

    with open(json_path, 'r') as f:
        metadata = json.load(f)

    # Find CSV resource in metadata
    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break

    if csv_url:
        import requests
        response = requests.get(csv_url)
        response.raise_for_status()
        with open(csv_path, 'wb') as f:
            f.write(response.content)


def _get_death_resource_list(**context: Dict[str, Any]) -> None:
    """Fetch the list of death-data resources."""
    import requests
    url = 'https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5'
    response = requests.get(url)
    response.raise_for_status()

    output_path = INGESTION_DIR / 'death_resources.json'
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)


def _get_death_resources(**context: Dict[str, Any]) -> None:
    """Download death-data files from the resource list."""
    import requests
    max_resources = 5
    resources_path = INGESTION_DIR / 'death_resources.json'

    with open(resources_path, 'r') as f:
        dataset = json.load(f)

    resources = dataset.get('resources', [])[:max_resources]
    for i, resource in enumerate(resources):
        url = resource.get('url')
        if url:
            response = requests.get(url)
            response.raise_for_status()
            file_path = INGESTION_DIR / f'death_{i}.txt'
            with open(file_path, 'wb') as f:
                f.write(response.content)


def _get_thermal_data(**context: Dict[str, Any]) -> None:
    """Extract thermal plant CSV data from metadata JSON."""
    json_path = INGESTION_DIR / 'thermal_plants.json'
    csv_path = INGESTION_DIR / 'thermal_plants_.csv'

    with open(json_path, 'r') as f:
        metadata = json.load(f)

    csv_url = None
    for resource in metadata.get('resources', []):
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break

    if csv_url:
        import requests
        response = requests.get(csv_url)
        response.raise_for_status()
        with open(csv_path, 'wb') as f:
            f.write(response.content)


def _import_nuclear_clean_data(**context: Dict[str, Any]) -> None:
    """Clean and transform nuclear plant data."""
    input_path = INGESTION_DIR / 'nuclear.csv'
    output_path = STAGING_DIR / 'nuclear_clean_datas.csv'

    with open(input_path, 'r') as infile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        with open(output_path, 'w', newline='') as outfile:
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                # Basic cleaning: strip whitespace from all fields
                cleaned_row = {k: v.strip() if v else v for k, v in row.items()}
                writer.writerow(cleaned_row)


def _import_thermal_clean_data(**context: Dict[str, Any]) -> None:
    """Clean and transform thermal plant data."""
    input_path = INGESTION_DIR / 'thermal_plants_.csv'
    output_path = STAGING_DIR / 'thermal_plants_clean.csv'

    with open(input_path, 'r') as infile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        with open(output_path, 'w', newline='') as outfile:
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                cleaned_row = {k: v.strip() if v else v for k, v in row.items()}
                writer.writerow(cleaned_row)


def _load_data_from_ingestion(**context: Dict[str, Any]) -> None:
    """Load death-data files and track imports in Redis."""
    redis_hook = RedisHook(redis_conn_id='redis_default')
    redis_conn = redis_hook.get_conn()

    death_files = list(INGESTION_DIR.glob('death_*.txt'))
    imported_files = []

    for file_path in death_files:
        with open(file_path, 'r') as f:
            content = f.read()
            redis_conn.rpush('death_raw', content)
            imported_files.append(str(file_path))

    # Track imported files
    for file_path in imported_files:
        redis_conn.sadd('imported_death_files', file_path)


def _cleanse_death_data(**context: Dict[str, Any]) -> None:
    """Process raw death data and generate SQL insertion statements."""
    redis_hook = RedisHook(redis_conn_id='redis_default')
    redis_conn = redis_hook.get_conn()

    # Read city geo data
    geo_data = {}
    geo_path = INGESTION_DIR / 'city_geo_loc.csv'
    if geo_path.exists():
        with open(geo_path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                geo_data[row.get('code_commune', '')] = row

    # Process death data from Redis
    death_raw_length = redis_conn.llen('death_raw')
    sql_statements = []

    for i in range(death_raw_length):
        raw_data = redis_conn.lindex('death_raw', i)
        if raw_data:
            # Parse and generate SQL (simplified example)
            lines = raw_data.decode('utf-8').strip().split('\n')
            for line in lines:
                if line.strip():
                    # Basic SQL generation - adjust based on actual data format
                    sql_statements.append(
                        f"INSERT INTO deaths (raw_data) VALUES ('{line.strip().replace(chr(39), chr(39)+chr(39))}');"
                    )

    # Write SQL to file
    sql_path = TMP_SQL_DIR / 'death_insert.sql'
    with open(sql_path, 'w') as f:
        f.write('\n'.join(sql_statements))


def _death_emptiness_check(**context: Dict[str, Any]) -> str:
    """Decide whether death-data persistence should proceed."""
    sql_path = TMP_SQL_DIR / 'death_insert.sql'

    if sql_path.exists() and sql_path.stat().st_size > 0:
        return 'staging_pipeline.store_deaths_in_postgres'
    else:
        return 'staging_pipeline.staging_end'


def _clean_tmp_death_files(**context: Dict[str, Any]) -> None:
    """Clean temporary death-data artifacts."""
    redis_hook = RedisHook(redis_conn_id='redis_default')
    redis_conn = redis_hook.get_conn()

    # Clean Redis keys
    redis_conn.delete('death_raw')
    redis_conn.delete('imported_death_files')

    # Clean temporary SQL file
    sql_path = TMP_SQL_DIR / 'death_insert.sql'
    if sql_path.exists():
        sql_path.unlink()


def _create_plant_persist_sql_query(**context: Dict[str, Any]) -> None:
    """Generate SQL insertion statements for plant data."""
    nuclear_path = STAGING_DIR / 'nuclear_clean_datas.csv'
    thermal_path = STAGING_DIR / 'thermal_plants_clean.csv'
    sql_path = TMP_SQL_DIR / 'plant_insert.sql'

    sql_statements = []

    # Process nuclear data
    if nuclear_path.exists():
        with open(nuclear_path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                # Generate INSERT statement - adjust column names as needed
                columns = ', '.join(row.keys())
                values = ', '.join([f"'{v.replace(chr(39), chr(39)+chr(39))}'" if v else 'NULL' for v in row.values()])
                sql_statements.append(f"INSERT INTO power_plants ({columns}) VALUES ({values});")

    # Process thermal data
    if thermal_path.exists():
        with open(thermal_path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                columns = ', '.join(row.keys())
                values = ', '.join([f"'{v.replace(chr(39), chr(39)+chr(39))}'" if v else 'NULL' for v in row.values()])
                sql_statements.append(f"INSERT INTO power_plants ({columns}) VALUES ({values});")

    # Write SQL to file
    with open(sql_path, 'w') as f:
        f.write('\n'.join(sql_statements))


# Create DAG
with DAG(
    dag_id='global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['government_data', 'etl'],
) as dag:

    # ============================================
    # Top-level markers
    # ============================================
    start_global = DummyOperator(
        task_id='start_global'
    )

    end_global = DummyOperator(
        task_id='end_global'
    )

    # ============================================
    # Ingestion Pipeline
    # ============================================
    ingestion_start = DummyOperator(
        task_id='ingestion_pipeline.start'
    )

    ingestion_end = DummyOperator(
        task_id='ingestion_pipeline.end'
    )

    # Ingestion tasks
    get_city_code_geo = BashOperator(
        task_id='ingestion_pipeline.get_city_code_geo',
        bash_command=(
            'curl -o {{ dag_run.conf.get("data_dir", "dags/data") }}/ingestion/city_geo_loc.csv '
            '"https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"'
        ),
    )

    get_nuclear_json = BashOperator(
        task_id='ingestion_pipeline.get_nuclear_json',
        bash_command=(
            'curl -o {{ dag_run.conf.get("data_dir", "dags/data") }}/ingestion/nuclear_plants.json '
            '"https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"'
        ),
    )

    get_death_resource_list = PythonOperator(
        task_id='ingestion_pipeline.get_death_resource_list',
        python_callable=_get_death_resource_list,
    )

    get_thermal_json = BashOperator(
        task_id='ingestion_pipeline.get_thermal_json',
        bash_command=(
            'curl -o {{ dag_run.conf.get("data_dir", "dags/data") }}/ingestion/thermal_plants.json '
            '"https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"'
        ),
    )

    get_nuclear_data = PythonOperator(
        task_id='ingestion_pipeline.get_nuclear_data',
        python_callable=_get_nuclear_data,
    )

    get_death_resources = PythonOperator(
        task_id='ingestion_pipeline.get_death_resources',
        python_callable=_get_death_resources,
    )

    get_thermal_data = PythonOperator(
        task_id='ingestion_pipeline.get_thermal_data',
        python_callable=_get_thermal_data,
    )

    # Ingestion dependencies
    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
    get_nuclear_json >> get_nuclear_data
    get_death_resource_list >> get_death_resources
    get_thermal_json >> get_thermal_data
    [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end

    # ============================================
    # Staging Pipeline
    # ============================================
    staging_start = DummyOperator(
        task_id='staging_pipeline.start'
    )

    staging_end = DummyOperator(
        task_id='staging_pipeline.staging_end'
    )

    # Staging tasks
    import_nuclear_clean_data = PythonOperator(
        task_id='staging_pipeline.import_nuclear_clean_data',
        python_callable=_import_nuclear_clean_data,
    )

    import_thermal_clean_data = PythonOperator(
        task_id='staging_pipeline.import_thermal_clean_data',
        python_callable=_import_thermal_clean_data,
    )

    create_power_plants_table = PostgresOperator(
        task_id='staging_pipeline.create_power_plants_table',
        postgres_conn_id='postgres_default',
        sql='sql/create_power_plant_table.sql',
    )

    create_death_table = PostgresOperator(
        task_id='staging_pipeline.create_death_table',
        postgres_conn_id='postgres_default',
        sql='sql/create_death_table.sql',
    )

    load_data_from_ingestion = PythonOperator(
        task_id='staging_pipeline.load_data_from_ingestion',
        python_callable=_load_data_from_ingestion,
    )

    cleanse_death_data = PythonOperator(
        task_id='staging_pipeline.cleanse_death_data',
        python_callable=_cleanse_death_data,
    )

    death_emptiness_check = BranchPythonOperator(
        task_id='staging_pipeline.death_emptiness_check',
        python_callable=_death_emptiness_check,
    )

    store_deaths_in_postgres = PostgresOperator(
        task_id='staging_pipeline.store_deaths_in_postgres',
        postgres_conn_id='postgres_default',
        sql='sql/tmp/death_insert.sql',
    )

    clean_tmp_death_files = PythonOperator(
        task_id='staging_pipeline.clean_tmp_death_files',
        python_callable=_clean_tmp_death_files,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    create_plant_persist_sql_query = PythonOperator(
        task_id='staging_pipeline.create_plant_persist_sql_query',
        python_callable=_create_plant_persist_sql_query,
    )

    store_plants_in_postgres = PostgresOperator(
        task_id='staging_pipeline.store_plants_in_postgres',
        postgres_conn_id='postgres_default',
        sql='sql/tmp/plant_insert.sql',
    )

    # Staging dependencies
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

    # ============================================
    # Top-level connections
    # ============================================
    start_global >> ingestion_start
    ingestion_end >> staging_start
    staging_end >> end_global