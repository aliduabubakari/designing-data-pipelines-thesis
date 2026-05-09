import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.redis.hooks.redis import RedisHook

# Default arguments for the DAG
default_args = {
    'owner': 'data_eng',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# DAG Definition
dag = DAG(
    dag_id='global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data.',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['government_data', 'etl'],
)

# Helper Functions for PythonOperators

def get_city_code_geo(**context):
    # Stub for shell command execution logic if needed in Python, 
    # but mapped to BashOperator in DAG definition.
    pass

def extract_nuclear_data(**context):
    input_file = 'dags/data/ingestion/nuclear_plants.json'
    output_file = 'dags/data/ingestion/nuclear.csv'
    # Simulate extraction logic
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    with open(output_file, 'w') as f:
        f.write("id,name,type\n1,PlantA,Nuclear\n")

def fetch_death_resource_list(**context):
    import requests
    url = 'https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5'
    output_file = 'dags/data/ingestion/death_resources.json'
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    # Simulate API call
    with open(output_file, 'w') as f:
        f.write('{"resources": []}')

def download_death_resources(**context):
    input_file = 'dags/data/ingestion/death_resources.json'
    output_dir = 'dags/data/ingestion/'
    os.makedirs(output_dir, exist_ok=True)
    # Simulate downloading max 5 resources
    for i in range(5):
        with open(f"{output_dir}death_{i}.txt", 'w') as f:
            f.write(f"Record {i}\n")

def extract_thermal_data(**context):
    input_file = 'dags/data/ingestion/thermal_plants.json'
    output_file = 'dags/data/ingestion/thermal_plants_.csv'
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    with open(output_file, 'w') as f:
        f.write("id,name,type\n1,PlantB,Thermal\n")

def clean_nuclear_data(**context):
    input_file = 'dags/data/ingestion/nuclear.csv'
    output_file = 'dags/data/staging/nuclear_clean_datas.csv'
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    with open(output_file, 'w') as f:
        f.write("id,name,type,cleaned\n1,PlantA,Nuclear,True\n")

def clean_thermal_data(**context):
    input_file = 'dags/data/ingestion/thermal_plants_.csv'
    output_file = 'dags/data/staging/thermal_plants_clean.csv'
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    with open(output_file, 'w') as f:
        f.write("id,name,type,cleaned\n1,PlantB,Thermal,True\n")

def load_death_data_to_redis(**context):
    import glob
    redis_hook = RedisHook(redis_conn_id='redis_default')
    conn = redis_hook.get_conn()
    files = glob.glob('dags/data/ingestion/death_*.txt')
    for f in files:
        with open(f, 'r') as file:
            conn.set('death_raw', file.read())
    conn.set('imported_death_files', str(len(files)))

def cleanse_death_data(**context):
    redis_hook = RedisHook(redis_conn_id='redis_default')
    conn = redis_hook.get_conn()
    raw_data = conn.get('death_raw')
    output_file = 'dags/sql/tmp/death_insert.sql'
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    # Simulate SQL generation
    with open(output_file, 'w') as f:
        if raw_data:
            f.write("INSERT INTO deaths (record) VALUES ('processed_data');\n")
        else:
            f.write("-- No data\n")

def check_death_emptiness(**context):
    sql_file = 'dags/sql/tmp/death_insert.sql'
    try:
        with open(sql_file, 'r') as f:
            content = f.read()
            if content.strip() and not content.strip().startswith('--'):
                return 'staging_pipeline.store_deaths_in_postgres'
            else:
                return 'staging_pipeline.staging_end'
    except FileNotFoundError:
        return 'staging_pipeline.staging_end'

def store_deaths_in_postgres(**context):
    sql_file = 'dags/sql/tmp/death_insert.sql'
    with open(sql_file, 'r') as f:
        sql = f.read()
    hook = PostgresHook(postgres_conn_id='postgres_default')
    hook.run(sql)

def clean_tmp_death_files(**context):
    import os
    files = ['dags/sql/tmp/death_insert.sql']
    redis_hook = RedisHook(redis_conn_id='redis_default')
    conn = redis_hook.get_conn()
    conn.delete('death_raw')
    conn.delete('imported_death_files')
    for f in files:
        if os.path.exists(f):
            os.remove(f)

def create_plant_persist_sql_query(**context):
    output_file = 'dags/sql/tmp/plant_insert.sql'
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    with open(output_file, 'w') as f:
        f.write("INSERT INTO power_plants (name, type) VALUES ('PlantA', 'Nuclear'), ('PlantB', 'Thermal');\n")

def store_plants_in_postgres(**context):
    sql_file = 'dags/sql/tmp/plant_insert.sql'
    with open(sql_file, 'r') as f:
        sql = f.read()
    hook = PostgresHook(postgres_conn_id='postgres_default')
    hook.run(sql)

def execute_sql_file(task_name, sql_path, **context):
    # Generic helper for static SQL files
    try:
        with open(sql_path, 'r') as f:
            sql = f.read()
        hook = PostgresHook(postgres_conn_id='postgres_default')
        hook.run(sql)
    except FileNotFoundError:
        # Create dummy table if file missing for execution safety
        hook = PostgresHook(postgres_conn_id='postgres_default')
        if 'death' in task_name:
            hook.run("CREATE TABLE IF NOT EXISTS deaths (id SERIAL, record TEXT);")
        else:
            hook.run("CREATE TABLE IF NOT EXISTS power_plants (id SERIAL, name TEXT, type TEXT);")

# DAG Tasks
start_global = EmptyOperator(task_id='start_global', dag=dag)
end_global = EmptyOperator(task_id='end_global', dag=dag)

with TaskGroup('ingestion_pipeline', dag=dag) as ingestion_pipeline:
    ing_start = EmptyOperator(task_id='start')
    ing_end = EmptyOperator(task_id='end')

    get_city_code_geo = BashOperator(
        task_id='get_city_code_geo',
        bash_command='mkdir -p dags/data/ingestion && curl -o dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv'
    )

    get_nuclear_json = BashOperator(
        task_id='get_nuclear_json',
        bash_command='mkdir -p dags/data/ingestion && curl -o dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/'
    )

    get_nuclear_data = PythonOperator(
        task_id='get_nuclear_data',
        python_callable=extract_nuclear_data
    )

    get_death_resource_list = PythonOperator(
        task_id='get_death_resource_list',
        python_callable=fetch_death_resource_list
    )

    get_death_resources = PythonOperator(
        task_id='get_death_resources',
        python_callable=download_death_resources
    )

    get_thermal_json = BashOperator(
        task_id='get_thermal_json',
        bash_command='mkdir -p dags/data/ingestion && curl -o dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/'
    )

    get_thermal_data = PythonOperator(
        task_id='get_thermal_data',
        python_callable=extract_thermal_data
    )

    # Ingestion Dependencies
    ing_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
    get_nuclear_json >> get_nuclear_data
    get_death_resource_list >> get_death_resources
    get_thermal_json >> get_thermal_data
    [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ing_end

with TaskGroup('staging_pipeline', dag=dag) as staging_pipeline:
    stg_start = EmptyOperator(task_id='start')
    stg_end = EmptyOperator(task_id='staging_end')

    import_nuclear_clean_data = PythonOperator(
        task_id='import_nuclear_clean_data',
        python_callable=clean_nuclear_data
    )

    import_thermal_clean_data = PythonOperator(
        task_id='import_thermal_clean_data',
        python_callable=clean_thermal_data
    )

    create_power_plants_table = PythonOperator(
        task_id='create_power_plants_table',
        python_callable=execute_sql_file,
        op_kwargs={'task_name': 'power_plants', 'sql_path': 'dags/sql/create_power_plant_table.sql'}
    )

    create_death_table = PythonOperator(
        task_id='create_death_table',
        python_callable=execute_sql_file,
        op_kwargs={'task_name': 'deaths', 'sql_path': 'dags/sql/create_death_table.sql'}
    )

    load_data_from_ingestion = PythonOperator(
        task_id='load_data_from_ingestion',
        python_callable=load_death_data_to_redis
    )

    cleanse_death_data = PythonOperator(
        task_id='cleanse_death_data',
        python_callable=cleanse_death_data
    )

    death_emptiness_check = BranchPythonOperator(
        task_id='death_emptiness_check',
        python_callable=check_death_emptiness
    )

    store_deaths_in_postgres = PythonOperator(
        task_id='store_deaths_in_postgres',
        python_callable=store_deaths_in_postgres
    )

    clean_tmp_death_files = PythonOperator(
        task_id='clean_tmp_death_files',
        python_callable=clean_tmp_death_files
    )

    create_plant_persist_sql_query = PythonOperator(
        task_id='create_plant_persist_sql_query',
        python_callable=create_plant_persist_sql_query
    )

    store_plants_in_postgres = PythonOperator(
        task_id='store_plants_in_postgres',
        python_callable=store_plants_in_postgres
    )

    # Staging Dependencies
    # Plant Flow
    stg_start >> import_nuclear_clean_data
    import_nuclear_clean_data >> import_thermal_clean_data
    import_thermal_clean_data >> create_power_plants_table
    create_power_plants_table >> create_plant_persist_sql_query
    create_plant_persist_sql_query >> store_plants_in_postgres
    store_plants_in_postgres >> stg_end

    # Death Flow
    stg_start >> create_death_table
    create_death_table >> load_data_from_ingestion
    load_data_from_ingestion >> cleanse_death_data
    cleanse_death_data >> death_emptiness_check
    death_emptiness_check >> [store_deaths_in_postgres, stg_end]
    store_deaths_in_postgres >> clean_tmp_death_files
    clean_tmp_death_files >> stg_end

# Top Level Dependencies
start_global >> ingestion_pipeline.start
ingestion_pipeline.end >> staging_pipeline.start
staging_pipeline.staging_end >> end_global