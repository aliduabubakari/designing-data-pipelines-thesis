from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import os
import json
import csv
import requests
import redis
import glob

# Default arguments for all tasks
default_args = {
    'owner': 'data-eng',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# Base directories
INGESTION_DIR = os.path.join(os.path.dirname(__file__), 'data', 'ingestion')
STAGING_DIR = os.path.join(os.path.dirname(__file__), 'data', 'staging')
SQL_DIR = os.path.join(os.path.dirname(__file__), 'sql')
TMP_SQL_DIR = os.path.join(SQL_DIR, 'tmp')

# Ensure directories exist
os.makedirs(INGESTION_DIR, exist_ok=True)
os.makedirs(STAGING_DIR, exist_ok=True)
os.makedirs(TMP_SQL_DIR, exist_ok=True)

# Redis connection
REDIS_HOST = 'redis'
REDIS_PORT = 6379
REDIS_DB = 0

# PostgreSQL connection ID
POSTGRES_CONN_ID = 'postgres_default'

# =============================================================================
# Ingestion Pipeline Python Callables
# =============================================================================

def get_death_resource_list(**context):
    """Fetch the list of death-data resources from data.gouv.fr API."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    response = requests.get(url)
    response.raise_for_status()
    output_path = os.path.join(INGESTION_DIR, 'death_resources.json')
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)
    print(f"Death resource list saved to {output_path}")

def get_death_resources(**context):
    """Download death-data files from the resource list."""
    input_path = os.path.join(INGESTION_DIR, 'death_resources.json')
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    resources = data.get('resources', [])
    max_resource = 5
    count = 0
    
    for resource in resources:
        if count >= max_resource:
            break
        resource_url = resource.get('url')
        if resource_url:
            try:
                response = requests.get(resource_url)
                response.raise_for_status()
                # Extract filename from URL or use a default
                filename = os.path.basename(resource_url) or f"death_{count}.txt"
                output_path = os.path.join(INGESTION_DIR, filename)
                with open(output_path, 'wb') as f:
                    f.write(response.content)
                print(f"Downloaded death resource to {output_path}")
                count += 1
            except Exception as e:
                print(f"Failed to download {resource_url}: {e}")

def get_nuclear_data(**context):
    """Extract nuclear plant CSV data from metadata JSON."""
    input_path = os.path.join(INGESTION_DIR, 'nuclear_plants.json')
    output_path = os.path.join(INGESTION_DIR, 'nuclear.csv')
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    # Extract resources and find CSV files
    resources = data.get('resources', [])
    csv_url = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if csv_url:
        response = requests.get(csv_url)
        response.raise_for_status()
        with open(output_path, 'wb') as f:
            f.write(response.content)
        print(f"Nuclear CSV data saved to {output_path}")
    else:
        print("No CSV resource found in nuclear plants metadata")

def get_thermal_data(**context):
    """Extract thermal plant CSV data from metadata JSON."""
    input_path = os.path.join(INGESTION_DIR, 'thermal_plants.json')
    output_path = os.path.join(INGESTION_DIR, 'thermal_plants_.csv')
    
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    # Extract resources and find CSV files
    resources = data.get('resources', [])
    csv_url = None
    for resource in resources:
        if resource.get('format', '').lower() == 'csv':
            csv_url = resource.get('url')
            break
    
    if csv_url:
        response = requests.get(csv_url)
        response.raise_for_status()
        with open(output_path, 'wb') as f:
            f.write(response.content)
        print(f"Thermal CSV data saved to {output_path}")
    else:
        print("No CSV resource found in thermal plants metadata")

# =============================================================================
# Staging Pipeline Python Callables
# =============================================================================

def import_nuclear_clean_data(**context):
    """Clean and transform nuclear plant data."""
    input_path = os.path.join(INGESTION_DIR, 'nuclear.csv')
    output_path = os.path.join(STAGING_DIR, 'nuclear_clean_datas.csv')
    
    # Basic cleaning: read CSV, perform transformations, write clean CSV
    with open(input_path, 'r', encoding='utf-8') as infile:
        reader = csv.DictReader(infile)
        rows = list(reader)
    
    # Simple cleaning: strip whitespace from all fields
    for row in rows:
        for key in row:
            if row[key]:
                row[key] = row[key].strip()
    
    if rows:
        with open(output_path, 'w', newline='', encoding='utf-8') as outfile:
            writer = csv.DictWriter(outfile, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        print(f"Cleaned nuclear data saved to {output_path}")
    else:
        print("No data found in nuclear CSV")

def import_thermal_clean_data(**context):
    """Clean and transform thermal plant data."""
    input_path = os.path.join(INGESTION_DIR, 'thermal_plants_.csv')
    output_path = os.path.join(STAGING_DIR, 'thermal_plants_clean.csv')
    
    # Basic cleaning: read CSV, perform transformations, write clean CSV
    with open(input_path, 'r', encoding='utf-8') as infile:
        reader = csv.DictReader(infile)
        rows = list(reader)
    
    # Simple cleaning: strip whitespace from all fields
    for row in rows:
        for key in row:
            if row[key]:
                row[key] = row[key].strip()
    
    if rows:
        with open(output_path, 'w', newline='', encoding='utf-8') as outfile:
            writer = csv.DictWriter(outfile, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        print(f"Cleaned thermal data saved to {output_path}")
    else:
        print("No data found in thermal CSV")

def load_data_from_ingestion(**context):
    """Load death-data files and track imports in Redis."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB)
    
    # Find all death_*.txt files
    death_files = glob.glob(os.path.join(INGESTION_DIR, 'death_*.txt'))
    
    imported_files = []
    for filepath in death_files:
        filename = os.path.basename(filepath)
        # Check if already imported
        if not r.sismember('imported_death_files', filename):
            with open(filepath, 'r', encoding='utf-8') as f:
                content = f.read()
            # Store content in Redis under death_raw key
            r.lpush('death_raw', content)
            r.sadd('imported_death_files', filename)
            imported_files.append(filename)
    
    print(f"Loaded {len(imported_files)} death files into Redis")

def cleanse_death_data(**context):
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB)
    
    # Load city geo data
    city_geo_path = os.path.join(INGESTION_DIR, 'city_geo_loc.csv')
    city_geo = {}
    if os.path.exists(city_geo_path):
        with open(city_geo_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                # Use postal code as key
                city_geo[row.get('code_postal', '')] = row
    
    # Get all death raw data from Redis
    death_entries = r.lrange('death_raw', 0, -1)
    
    sql_statements = []
    for entry in death_entries:
        entry_str = entry.decode('utf-8') if isinstance(entry, bytes) else entry
        # Basic parsing of death record (simplified)
        # In a real implementation, this would parse the specific format
        lines = entry_str.strip().split('\n')
        for line in lines:
            if line.strip():
                # Generate INSERT statement (simplified)
                # Actual implementation would parse fields properly
                sql = f"INSERT INTO deaths (raw_data) VALUES ('{line.strip().replace(chr(39), chr(39)+chr(39))}');"
                sql_statements.append(sql)
    
    # Write SQL to file
    output_path = os.path.join(TMP_SQL_DIR, 'death_insert.sql')
    with open(output_path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(sql_statements))
    
    print(f"Generated {len(sql_statements)} death INSERT statements")

def death_emptiness_check(**context):
    """Decide whether death-data persistence should proceed."""
    sql_path = os.path.join(TMP_SQL_DIR, 'death_insert.sql')
    
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return 'staging_pipeline.store_deaths_in_postgres'
    else:
        return 'staging_pipeline.staging_end'

def clean_tmp_death_files(**context):
    """Clean temporary death-data artifacts."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB)
    
    # Clear Redis keys
    r.delete('death_raw')
    r.delete('imported_death_files')
    
    # Remove SQL file
    sql_path = os.path.join(TMP_SQL_DIR, 'death_insert.sql')
    if os.path.exists(sql_path):
        os.remove(sql_path)
    
    print("Cleaned temporary death data artifacts")

def create_plant_persist_sql_query(**context):
    """Generate SQL insertion statements for plant data."""
    thermal_path = os.path.join(STAGING_DIR, 'thermal_plants_clean.csv')
    nuclear_path = os.path.join(STAGING_DIR, 'nuclear_clean_datas.csv')
    
    sql_statements = []
    
    # Process thermal plants
    if os.path.exists(thermal_path):
        with open(thermal_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                # Generate INSERT statement (simplified)
                columns = ', '.join(row.keys())
                values = ', '.join([f"'{v.replace(chr(39), chr(39)+chr(39))}'" if v else 'NULL' for v in row.values()])
                sql = f"INSERT INTO power_plants ({columns}) VALUES ({values});"
                sql_statements.append(sql)
    
    # Process nuclear plants
    if os.path.exists(nuclear_path):
        with open(nuclear_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                # Generate INSERT statement (simplified)
                columns = ', '.join(row.keys())
                values = ', '.join([f"'{v.replace(chr(39), chr(39)+chr(39))}'" if v else 'NULL' for v in row.values()])
                sql = f"INSERT INTO power_plants ({columns}) VALUES ({values});"
                sql_statements.append(sql)
    
    # Write SQL to file
    output_path = os.path.join(TMP_SQL_DIR, 'plant_insert.sql')
    with open(output_path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(sql_statements))
    
    print(f"Generated {len(sql_statements)} plant INSERT statements")

# =============================================================================
# DAG Definition
# =============================================================================

with DAG(
    dag_id='global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading',
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=['government_data', 'etl'],
) as dag:

    # =========================================================================
    # Top-level markers
    # =========================================================================
    start_global = DummyOperator(
        task_id='start_global',
    )

    end_global = DummyOperator(
        task_id='end_global',
    )

    # =========================================================================
    # Ingestion Pipeline Group (modeled as tasks with prefix)
    # =========================================================================
    ingestion_start = DummyOperator(
        task_id='ingestion_pipeline.start',
    )

    ingestion_end = DummyOperator(
        task_id='ingestion_pipeline.end',
    )

    get_city_code_geo = BashOperator(
        task_id='ingestion_pipeline.get_city_code_geo',
        bash_command=f'curl -o {INGESTION_DIR}/city_geo_loc.csv "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"',
    )

    get_nuclear_json = BashOperator(
        task_id='ingestion_pipeline.get_nuclear_json',
        bash_command=f'curl -o {INGESTION_DIR}/nuclear_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"',
    )

    get_thermal_json = BashOperator(
        task_id='ingestion_pipeline.get_thermal_json',
        bash_command=f'curl -o {INGESTION_DIR}/thermal_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"',
    )

    get_death_resource_list_task = PythonOperator(
        task_id='ingestion_pipeline.get_death_resource_list',
        python_callable=get_death_resource_list,
    )

    get_death_resources_task = PythonOperator(
        task_id='ingestion_pipeline.get_death_resources',
        python_callable=get_death_resources,
    )

    get_nuclear_data_task = PythonOperator(
        task_id='ingestion_pipeline.get_nuclear_data',
        python_callable=get_nuclear_data,
    )

    get_thermal_data_task = PythonOperator(
        task_id='ingestion_pipeline.get_thermal_data',
        python_callable=get_thermal_data,
    )

    # =========================================================================
    # Staging Pipeline Group (modeled as tasks with prefix)
    # =========================================================================
    staging_start = DummyOperator(
        task_id='staging_pipeline.start',
    )

    staging_end = DummyOperator(
        task_id='staging_pipeline.staging_end',
        trigger_rule='none_failed_or_skipped',
    )

    import_nuclear_clean_data_task = PythonOperator(
        task_id='staging_pipeline.import_nuclear_clean_data',
        python_callable=import_nuclear_clean_data,
    )

    import_thermal_clean_data_task = PythonOperator(
        task_id='staging_pipeline.import_thermal_clean_data',
        python_callable=import_thermal_clean_data,
    )

    create_power_plants_table = PostgresOperator(
        task_id='staging_pipeline.create_power_plants_table',
        postgres_conn_id=POSTGRES_CONN_ID,
        sql=os.path.join(SQL_DIR, 'create_power_plant_table.sql'),
    )

    create_death_table = PostgresOperator(
        task_id='staging_pipeline.create_death_table',
        postgres_conn_id=POSTGRES_CONN_ID,
        sql=os.path.join(SQL_DIR, 'create_death_table.sql'),
    )

    load_data_from_ingestion_task = PythonOperator(
        task_id='staging_pipeline.load_data_from_ingestion',
        python_callable=load_data_from_ingestion,
    )

    cleanse_death_data_task = PythonOperator(
        task_id='staging_pipeline.cleanse_death_data',
        python_callable=cleanse_death_data,
    )

    death_emptiness_check_task = BranchPythonOperator(
        task_id='staging_pipeline.death_emptiness_check',
        python_callable=death_emptiness_check,
    )

    store_deaths_in_postgres = PostgresOperator(
        task_id='staging_pipeline.store_deaths_in_postgres',
        postgres_conn_id=POSTGRES_CONN_ID,
        sql=os.path.join(TMP_SQL_DIR, 'death_insert.sql'),
    )

    clean_tmp_death_files_task = PythonOperator(
        task_id='staging_pipeline.clean_tmp_death_files',
        python_callable=clean_tmp_death_files,
    )

    create_plant_persist_sql_query_task = PythonOperator(
        task_id='staging_pipeline.create_plant_persist_sql_query',
        python_callable=create_plant_persist_sql_query,
    )

    store_plants_in_postgres = PostgresOperator(
        task_id='staging_pipeline.store_plants_in_postgres',
        postgres_conn_id=POSTGRES_CONN_ID,
        sql=os.path.join(TMP_SQL_DIR, 'plant_insert.sql'),
    )

    # =========================================================================
    # Top-level dependencies
    # =========================================================================
    start_global >> ingestion_start
    ingestion_end >> staging_start
    staging_end >> end_global

    # =========================================================================
    # Ingestion Pipeline dependencies
    # =========================================================================
    ingestion_start >> get_city_code_geo
    ingestion_start >> get_nuclear_json
    ingestion_start >> get_death_resource_list_task
    ingestion_start >> get_thermal_json

    get_nuclear_json >> get_nuclear_data_task
    get_death_resource_list_task >> get_death_resources_task
    get_thermal_json >> get_thermal_data_task

    get_nuclear_data_task >> ingestion_end
    get_death_resources_task >> ingestion_end
    get_thermal_data_task >> ingestion_end
    get_city_code_geo >> ingestion_end

    # =========================================================================
    # Staging Pipeline dependencies
    # =========================================================================
    staging_start >> import_nuclear_clean_data_task
    staging_start >> import_thermal_clean_data_task
    staging_start >> create_power_plants_table
    staging_start >> create_death_table

    # Death data flow
    create_death_table >> load_data_from_ingestion_task
    load_data_from_ingestion_task >> cleanse_death_data_task
    cleanse_death_data_task >> death_emptiness_check_task
    death_emptiness_check_task >> store_deaths_in_postgres
    death_emptiness_check_task >> staging_end
    store_deaths_in_postgres >> clean_tmp_death_files_task
    clean_tmp_death_files_task >> staging_end

    # Plant data flow
    import_nuclear_clean_data_task >> import_thermal_clean_data_task
    import_thermal_clean_data_task >> create_power_plants_table
    create_power_plants_table >> create_plant_persist_sql_query_task
    create_plant_persist_sql_query_task >> store_plants_in_postgres
    store_plants_in_postgres >> staging_end