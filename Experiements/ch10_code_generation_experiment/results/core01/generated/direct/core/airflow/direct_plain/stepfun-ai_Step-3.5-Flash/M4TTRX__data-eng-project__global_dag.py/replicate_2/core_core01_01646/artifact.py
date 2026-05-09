import os
import json
import csv
import requests
import redis
from datetime import timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable

# Default arguments
default_args = {
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
}

# Paths
BASE_DIR = os.path.dirname(__file__)
DATA_DIR = os.path.join(BASE_DIR, 'data')
INGESTION_DIR = os.path.join(DATA_DIR, 'ingestion')
STAGING_DIR = os.path.join(DATA_DIR, 'staging')
SQL_DIR = os.path.join(BASE_DIR, 'sql')
TMP_SQL_DIR = os.path.join(SQL_DIR, 'tmp')

# Ensure directories exist
for dir_path in [DATA_DIR, INGESTION_DIR, STAGING_DIR, SQL_DIR, TMP_SQL_DIR]:
    os.makedirs(dir_path, exist_ok=True)

# Python callable functions
def get_nuclear_data():
    """Extract nuclear plant CSV data from metadata."""
    input_path = os.path.join(INGESTION_DIR, 'nuclear_plants.json')
    output_path = os.path.join(INGESTION_DIR, 'nuclear.csv')
    with open(input_path, 'r') as f:
        data = json.load(f)
    # Assuming data has a 'data' key with list of records
    records = data.get('data', [])
    if records:
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=records[0].keys())
            writer.writeheader()
            writer.writerows(records)

def get_death_resource_list():
    """Fetch the list of death-data resources."""
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    output_path = os.path.join(INGESTION_DIR, 'death_resources.json')
    response = requests.get(url)
    response.raise_for_status()
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)

def get_death_resources(max_resource=5):
    """Download death-data files from the resource list."""
    input_path = os.path.join(INGESTION_DIR, 'death_resources.json')
    with open(input_path, 'r') as f:
        dataset = json.load(f)
    resources = dataset.get('data', {}).get('resources', [])[:max_resource]
    for resource in resources:
        resource_id = resource.get('id', 'unknown')
        file_url = resource.get('url')
        if file_url:
            output_path = os.path.join(INGESTION_DIR, f'death_{resource_id}.txt')
            response = requests.get(file_url)
            response.raise_for_status()
            with open(output_path, 'wb') as f:
                f.write(response.content)

def get_thermal_data():
    """Extract thermal plant CSV data from metadata."""
    input_path = os.path.join(INGESTION_DIR, 'thermal_plants.json')
    output_path = os.path.join(INGESTION_DIR, 'thermal_plants_.csv')
    with open(input_path, 'r') as f:
        data = json.load(f)
    records = data.get('data', [])
    if records:
        with open(output_path, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=records[0].keys())
            writer.writeheader()
            writer.writerows(records)

def import_nuclear_clean_data():
    """Clean and transform nuclear plant data."""
    input_path = os.path.join(INGESTION_DIR, 'nuclear.csv')
    output_path = os.path.join(STAGING_DIR, 'nuclear_clean_datas.csv')
    with open(input_path, 'r') as infile, open(output_path, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            # Minimal cleaning: drop rows with missing key fields
            if all(row.get(field) for field in fieldnames[:3]):
                writer.writerow(row)

def import_thermal_clean_data():
    """Clean and transform thermal plant data."""
    input_path = os.path.join(INGESTION_DIR, 'thermal_plants_.csv')
    output_path = os.path.join(STAGING_DIR, 'thermal_plants_clean.csv')
    with open(input_path, 'r') as infile, open(output_path, 'w', newline='') as outfile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            if all(row.get(field) for field in fieldnames[:3]):
                writer.writerow(row)

def load_data_from_ingestion():
    """Load death-data files and track imports in Redis."""
    r = redis.Redis(host='redis', port=6379, decode_responses=True)
    death_files = []
    for file in os.listdir(INGESTION_DIR):
        if file.startswith('death_') and file.endswith('.txt'):
            file_path = os.path.join(INGESTION_DIR, file)
            with open(file_path, 'r') as f:
                content = f.read()
            # Store each file's content in Redis set? Or concatenate?
            # For simplicity, store each file as a separate key
            r.set(f'death_file:{file}', content)
            death_files.append(file)
    r.set('imported_death_files', json.dumps(death_files))
    # Also store raw death data under a single key? The description says redis_key:death_raw
    # We'll store all file contents concatenated? Or store the list?
    # We'll store the list of file contents as a JSON array
    all_contents = []
    for file in death_files:
        content = r.get(f'death_file:{file}')
        if content:
            all_contents.append(content)
    r.set('death_raw', json.dumps(all_contents))

def cleanse_death_data():
    """Process raw death data and generate SQL insertion statements."""
    r = redis.Redis(host='redis', port=6379, decode_responses=True)
    city_geo_path = os.path.join(INGESTION_DIR, 'city_geo_loc.csv')
    output_sql_path = os.path.join(TMP_SQL_DIR, 'death_insert.sql')
    
    # Load city geo data
    city_geo = {}
    with open(city_geo_path, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            city_geo[row['code_commune']] = row['nom_commune']
    
    # Load death data from Redis
    death_raw = r.get('death_raw')
    if not death_raw:
        death_records = []
    else:
        death_files = json.loads(death_raw)
        death_records = []
        for file_content in death_files:
            # Assuming each file is a list of records? Or a single record?
            # We'll assume each file is a JSON list of records
            try:
                records = json.loads(file_content)
                death_records.extend(records)
            except json.JSONDecodeError:
                # If not JSON, treat as single record? Skip for now.
                pass
    
    # Generate SQL
    with open(output_sql_path, 'w') as f:
        for record in death_records:
            # Extract city code and look up name
            city_code = record.get('city_code', '')
            city_name = city_geo.get(city_code, 'Unknown')
            # Build insert statement - assume table deaths has columns: id, city_code, city_name, date, value
            # We'll generate a parameterized insert
            insert_sql = f"INSERT INTO deaths (city_code, city_name, date, value) VALUES ('{city_code}', '{city_name}', '{record.get('date', '')}', {record.get('value', 0)});\n"
            f.write(insert_sql)

def death_emptiness_check():
    """Decide whether death-data persistence should proceed."""
    sql_path = os.path.join(TMP_SQL_DIR, 'death_insert.sql')
    if not os.path.exists(sql_path) or os.path.getsize(sql_path) == 0:
        return 'staging_pipeline.staging_end'
    return 'staging_pipeline.store_deaths_in_postgres'

def clean_tmp_death_files():
    """Clean temporary death-data artifacts."""
    r = redis.Redis(host='redis', port=6379, decode_responses=True)
    r.delete('death_raw')
    r.delete('imported_death_files')
    sql_path = os.path.join(TMP_SQL_DIR, 'death_insert.sql')
    if os.path.exists(sql_path):
        os.remove(sql_path)

def create_plant_persist_sql_query():
    """Generate SQL insertion statements for plant data."""
    nuclear_path = os.path.join(STAGING_DIR, 'nuclear_clean_datas.csv')
    thermal_path = os.path.join(STAGING_DIR, 'thermal_plants_clean.csv')
    output_sql_path = os.path.join(TMP_SQL_DIR, 'plant_insert.sql')
    
    # Read both CSVs and combine
    all_records = []
    for file_path in [nuclear_path, thermal_path]:
        with open(file_path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                all_records.append(row)
    
    # Generate insert SQL for power_plants table
    # Assume table has columns: id, name, type, capacity, city_code, city_name
    with open(output_sql_path, 'w') as f:
        for record in all_records:
            insert_sql = f"INSERT INTO power_plants (name, type, capacity, city_code, city_name) VALUES ('{record.get('name', '')}', '{record.get('type', '')}', {record.get('capacity', 0)}, '{record.get('city_code', '')}', '{record.get('city_name', '')}');\n"
            f.write(insert_sql)

with DAG(
    'global_dag',
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    description='Government Data Integration Pipeline',
    tags=['government_data', 'staged_etl'],
) as dag:
    
    start_global = DummyOperator(task_id='start_global')
    end_global = DummyOperator(task_id='end_global')
    
    # Ingestion Pipeline Group
    with TaskGroup('ingestion_pipeline') as ingestion_pipeline:
        ingestion_start = DummyOperator(task_id='start')
        
        get_city_code_geo = BashOperator(
            task_id='get_city_code_geo',
            bash_command=f'curl -sSL -o {INGESTION_DIR}/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv',
        )
        
        get_nuclear_json = BashOperator(
            task_id='get_nuclear_json',
            bash_command=f'curl -sSL -o {INGESTION_DIR}/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/',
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
            op_kwargs={'max_resource': 5},
        )
        
        get_thermal_json = BashOperator(
            task_id='get_thermal_json',
            bash_command=f'curl -sSL -o {INGESTION_DIR}/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/',
        )
        
        get_thermal_data = PythonOperator(
            task_id='get_thermal_data',
            python_callable=get_thermal_data,
        )
        
        ingestion_end = DummyOperator(task_id='end')
        
        # Dependencies
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data >> ingestion_end
        get_death_resource_list >> get_death_resources >> ingestion_end
        get_thermal_json >> get_thermal_data >> ingestion_end
        get_city_code_geo >> ingestion_end
    
    # Staging Pipeline Group
    with TaskGroup('staging_pipeline') as staging_pipeline:
        staging_start = DummyOperator(task_id='start')
        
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
            sql=os.path.join(SQL_DIR, 'create_power_plant_table.sql'),
        )
        
        create_death_table = PostgresOperator(
            task_id='create_death_table',
            postgres_conn_id='postgres_default',
            sql=os.path.join(SQL_DIR, 'create_death_table.sql'),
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
        
        store_deaths_in_postgres = PostgresOperator(
            task_id='store_deaths_in_postgres',
            postgres_conn_id='postgres_default',
            sql=os.path.join(TMP_SQL_DIR, 'death_insert.sql'),
        )
        
        clean_tmp_death_files = PythonOperator(
            task_id='clean_tmp_death_files',
            python_callable=clean_tmp_death_files,
        )
        
        create_plant_persist_sql_query = PythonOperator(
            task_id='create_plant_persist_sql_query',
            python_callable=create_plant_persist_sql_query,
        )
        
        store_plants_in_postgres = PostgresOperator(
            task_id='store_plants_in_postgres',
            postgres_conn_id='postgres_default',
            sql=os.path.join(TMP_SQL_DIR, 'plant_insert.sql'),
        )
        
        staging_end = DummyOperator(task_id='staging_end')
        
        # Dependencies
        staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
        import_nuclear_clean_data >> import_thermal_clean_data >> create_power_plants_table
        create_death_table >> load_data_from_ingestion >> cleanse_death_data >> death_emptiness_check
        create_power_plants_table >> create_plant_persist_sql_query >> store_plants_in_postgres
        death_emptiness_check >> [store_deaths_in_postgres, staging_end]
        store_deaths_in_postgres >> clean_tmp_death_files >> staging_end
        store_plants_in_postgres >> staging_end
    
    # Top-level dependencies
    start_global >> ingestion_pipeline >> staging_pipeline >> end_global