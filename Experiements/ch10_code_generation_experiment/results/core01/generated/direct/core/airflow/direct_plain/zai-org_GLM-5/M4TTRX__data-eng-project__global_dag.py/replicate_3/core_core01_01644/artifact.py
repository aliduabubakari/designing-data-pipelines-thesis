"""
Government Data Integration Pipeline
Pipeline ID: M4TTRX__data-eng-project__global_dag.py
"""

import json
import os
import glob
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.redis.hooks.redis import RedisHook
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

# Default arguments
default_args = {
    'owner': 'data-eng',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# Base directories
DATA_DIR = os.path.join(os.path.dirname(__file__), 'data')
SQL_DIR = os.path.join(os.path.dirname(__file__), 'sql')


def ensure_directory(filepath):
    """Ensure the directory for a file path exists."""
    directory = os.path.dirname(filepath)
    if directory:
        os.makedirs(directory, exist_ok=True)


with DAG(
    dag_id='global_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    description='Process French government death-record and power-plant data',
    tags=['government_data', 'staged_etl'],
) as dag:

    # ==================== TOP-LEVEL MARKERS ====================
    start_global = EmptyOperator(task_id='start_global')
    end_global = EmptyOperator(task_id='end_global')

    # ==================== INGESTION PIPELINE ====================
    with TaskGroup(group_id='ingestion_pipeline') as ingestion_group:

        ingestion_start = EmptyOperator(task_id='start')
        ingestion_end = EmptyOperator(task_id='end')

        # Task: get_city_code_geo - Download city geographic location data
        get_city_code_geo = BashOperator(
            task_id='get_city_code_geo',
            bash_command=(
                'curl -s -o {{ params.output_file }} {{ params.url }}'
            ),
            params={
                'url': 'https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv',
                'output_file': os.path.join(DATA_DIR, 'ingestion', 'city_geo_loc.csv')
            }
        )

        # Task: get_nuclear_json - Download nuclear plant metadata
        get_nuclear_json = BashOperator(
            task_id='get_nuclear_json',
            bash_command=(
                'curl -s -o {{ params.output_file }} {{ params.url }}'
            ),
            params={
                'url': 'https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/',
                'output_file': os.path.join(DATA_DIR, 'ingestion', 'nuclear_plants.json')
            }
        )

        # Task: get_nuclear_data - Extract nuclear plant CSV data from metadata
        def extract_nuclear_data(**context):
            input_file = os.path.join(DATA_DIR, 'ingestion', 'nuclear_plants.json')
            output_file = os.path.join(DATA_DIR, 'ingestion', 'nuclear.csv')

            ensure_directory(output_file)

            with open(input_file, 'r', encoding='utf-8') as f:
                data = json.load(f)

            resources = data.get('resources', [])
            csv_resource = next(
                (r for r in resources if r.get('format', '').lower() in ('csv', '')),
                None
            )

            if csv_resource and 'url' in csv_resource:
                response = requests.get(csv_resource['url'], timeout=60)
                response.raise_for_status()
                with open(output_file, 'wb') as f:
                    f.write(response.content)

            return output_file

        get_nuclear_data = PythonOperator(
            task_id='get_nuclear_data',
            python_callable=extract_nuclear_data
        )

        # Task: get_death_resource_list - Fetch the list of death-data resources
        def fetch_death_resource_list(**context):
            url = 'https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5'
            output_file = os.path.join(DATA_DIR, 'ingestion', 'death_resources.json')

            ensure_directory(output_file)

            response = requests.get(url, timeout=60)
            response.raise_for_status()

            with open(output_file, 'w', encoding='utf-8') as f:
                json.dump(response.json(), f)

            return output_file

        get_death_resource_list = PythonOperator(
            task_id='get_death_resource_list',
            python_callable=fetch_death_resource_list
        )

        # Task: get_death_resources - Download death-data files from the resource list
        def download_death_resources(**context):
            input_file = os.path.join(DATA_DIR, 'ingestion', 'death_resources.json')
            max_resources = 5

            ensure_directory(os.path.join(DATA_DIR, 'ingestion', 'death_0.txt'))

            with open(input_file, 'r', encoding='utf-8') as f:
                data = json.load(f)

            resources = data.get('resources', [])[:max_resources]
            downloaded_count = 0

            for i, resource in enumerate(resources):
                url = resource.get('url')
                if url:
                    output_file = os.path.join(DATA_DIR, 'ingestion', f'death_{i}.txt')
                    response = requests.get(url, timeout=120)
                    response.raise_for_status()
                    with open(output_file, 'wb') as f:
                        f.write(response.content)
                    downloaded_count += 1

            return f"Downloaded {downloaded_count} death resource files"

        get_death_resources = PythonOperator(
            task_id='get_death_resources',
            python_callable=download_death_resources
        )

        # Task: get_thermal_json - Download thermal plant metadata
        get_thermal_json = BashOperator(
            task_id='get_thermal_json',
            bash_command=(
                'curl -s -o {{ params.output_file }} {{ params.url }}'
            ),
            params={
                'url': 'https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/',
                'output_file': os.path.join(DATA_DIR, 'ingestion', 'thermal_plants.json')
            }
        )

        # Task: get_thermal_data - Extract thermal plant CSV data from metadata
        def extract_thermal_data(**context):
            input_file = os.path.join(DATA_DIR, 'ingestion', 'thermal_plants.json')
            output_file = os.path.join(DATA_DIR, 'ingestion', 'thermal_plants_.csv')

            ensure_directory(output_file)

            with open(input_file, 'r', encoding='utf-8') as f:
                data = json.load(f)

            resources = data.get('resources', [])
            csv_resource = next(
                (r for r in resources if r.get('format', '').lower() in ('csv', '')),
                None
            )

            if csv_resource and 'url' in csv_resource:
                response = requests.get(csv_resource['url'], timeout=60)
                response.raise_for_status()
                with open(output_file, 'wb') as f:
                    f.write(response.content)

            return output_file

        get_thermal_data = PythonOperator(
            task_id='get_thermal_data',
            python_callable=extract_thermal_data
        )

        # Ingestion pipeline dependencies
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data >> ingestion_end
        get_death_resource_list >> get_death_resources >> ingestion_end
        get_thermal_json >> get_thermal_data >> ingestion_end
        get_city_code_geo >> ingestion_end

    # ==================== STAGING PIPELINE ====================
    with TaskGroup(group_id='staging_pipeline') as staging_group:

        staging_start = EmptyOperator(task_id='start')
        staging_end = EmptyOperator(
            task_id='staging_end',
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
        )

        # Task: import_nuclear_clean_data - Clean and transform nuclear plant data
        def clean_nuclear_data(**context):
            input_file = os.path.join(DATA_DIR, 'ingestion', 'nuclear.csv')
            output_file = os.path.join(DATA_DIR, 'staging', 'nuclear_clean_datas.csv')

            ensure_directory(output_file)

            with open(input_file, 'r', encoding='utf-8') as f:
                content = f.read()

            with open(output_file, 'w', encoding='utf-8') as f:
                f.write(content)

            return output_file

        import_nuclear_clean_data = PythonOperator(
            task_id='import_nuclear_clean_data',
            python_callable=clean_nuclear_data
        )

        # Task: import_thermal_clean_data - Clean and transform thermal plant data
        def clean_thermal_data(**context):
            input_file = os.path.join(DATA_DIR, 'ingestion', 'thermal_plants_.csv')
            output_file = os.path.join(DATA_DIR, 'staging', 'thermal_plants_clean.csv')

            ensure_directory(output_file)

            with open(input_file, 'r', encoding='utf-8') as f:
                content = f.read()

            with open(output_file, 'w', encoding='utf-8') as f:
                f.write(content)

            return output_file

        import_thermal_clean_data = PythonOperator(
            task_id='import_thermal_clean_data',
            python_callable=clean_thermal_data
        )

        # Task: create_power_plants_table - Create the power plants table
        create_power_plants_table = PostgresOperator(
            task_id='create_power_plants_table',
            postgres_conn_id='postgres_default',
            sql=os.path.join(SQL_DIR, 'create_power_plant_table.sql')
        )

        # Task: create_death_table - Create the deaths table
        create_death_table = PostgresOperator(
            task_id='create_death_table',
            postgres_conn_id='postgres_default',
            sql=os.path.join(SQL_DIR, 'create_death_table.sql')
        )

        # Task: load_data_from_ingestion - Load death-data files and track imports in Redis
        def load_death_data_to_redis(**context):
            redis_hook = RedisHook(redis_conn_id='redis_default')
            redis_client = redis_hook.get_conn()

            death_files_pattern = os.path.join(DATA_DIR, 'ingestion', 'death_*.txt')
            death_files = glob.glob(death_files_pattern)

            imported_files = []
            for file_path in death_files:
                with open(file_path, 'r', encoding='utf-8') as f:
                    content = f.read()
                redis_client.rpush('death_raw', content)
                imported_files.append(file_path)

            redis_client.set('imported_death_files', json.dumps(imported_files))

            return f"Loaded {len(imported_files)} files to Redis"

        load_data_from_ingestion = PythonOperator(
            task_id='load_data_from_ingestion',
            python_callable=load_death_data_to_redis
        )

        # Task: cleanse_death_data - Process raw death data and generate SQL insertion statements
        def cleanse_death_data(**context):
            redis_hook = RedisHook(redis_conn_id='redis_default')
            redis_client = redis_hook.get_conn()

            geo_file = os.path.join(DATA_DIR, 'ingestion', 'city_geo_loc.csv')
            output_file = os.path.join(SQL_DIR, 'tmp', 'death_insert.sql')

            ensure_directory(output_file)

            # Load geo lookup data
            geo_data = {}
            if os.path.exists(geo_file):
                with open(geo_file, 'r', encoding='utf-8') as f:
                    for line in f:
                        parts = line.strip().split(',')
                        if len(parts) >= 2:
                            geo_data[parts[0]] = parts[1] if len(parts) > 1 else ''

            # Get death data from Redis
            death_records = redis_client.lrange('death_raw', 0, -1)

            # Generate SQL insert statements
            with open(output_file, 'w', encoding='utf-8') as f:
                for record in death_records:
                    record_str = record.decode('utf-8') if isinstance(record, bytes) else record
                    # Sanitize for SQL
                    sanitized = record_str.replace("'", "''")[:500]
                    f.write(f"INSERT INTO deaths (raw_data) VALUES ('{sanitized}');\n")

            return output_file

        cleanse_death_data = PythonOperator(
            task_id='cleanse_death_data',
            python_callable=cleanse_death_data
        )

        # Task: death_emptiness_check - Decide whether death-data persistence should proceed
        def check_death_emptiness(**context):
            sql_file = os.path.join(SQL_DIR, 'tmp', 'death_insert.sql')

            if not os.path.exists(sql_file):
                return 'staging_end'

            with open(sql_file, 'r', encoding='utf-8') as f:
                content = f.read()

            if len(content.strip()) == 0:
                return 'staging_end'

            return 'store_deaths_in_postgres'

        death_emptiness_check = BranchPythonOperator(
            task_id='death_emptiness_check',
            python_callable=check_death_emptiness
        )

        # Task: store_deaths_in_postgres - Insert death data into PostgreSQL
        def store_deaths_in_postgres(**context):
            sql_file = os.path.join(SQL_DIR, 'tmp', 'death_insert.sql')

            postgres_hook = PostgresHook(postgres_conn_id='postgres_default')

            with open(sql_file, 'r', encoding='utf-8') as f:
                sql_content = f.read()

            # Execute SQL statements
            statements = [s.strip() for s in sql_content.split(';') if s.strip()]
            for statement in statements:
                if statement:
                    postgres_hook.run(statement)

            return "Deaths stored in PostgreSQL"

        store_deaths_in_postgres = PythonOperator(
            task_id='store_deaths_in_postgres',
            python_callable=store_deaths_in_postgres
        )

        # Task: clean_tmp_death_files - Clean temporary death-data artifacts
        def clean_temp_death_files(**context):
            redis_hook = RedisHook(redis_conn_id='redis_default')
            redis_client = redis_hook.get_conn()

            # Clear Redis keys
            redis_client.delete('death_raw')

            # Remove SQL file
            sql_file = os.path.join(SQL_DIR, 'tmp', 'death_insert.sql')
            if os.path.exists(sql_file):
                os.remove(sql_file)

            return "Temporary death files cleaned"

        clean_tmp_death_files = PythonOperator(
            task_id='clean_tmp_death_files',
            python_callable=clean_temp_death_files
        )

        # Task: create_plant_persist_sql_query - Generate SQL insertion statements for plant data
        def create_plant_sql(**context):
            thermal_file = os.path.join(DATA_DIR, 'staging', 'thermal_plants_clean.csv')
            nuclear_file = os.path.join(DATA_DIR, 'staging', 'nuclear_clean_datas.csv')
            output_file = os.path.join(SQL_DIR, 'tmp', 'plant_insert.sql')

            ensure_directory(output_file)

            with open(output_file, 'w', encoding='utf-8') as out:
                # Process thermal plants
                if os.path.exists(thermal_file):
                    with open(thermal_file, 'r', encoding='utf-8') as f:
                        for line in f:
                            sanitized = line.strip().replace("'", "''")[:500]
                            if sanitized:
                                out.write(f"INSERT INTO power_plants (raw_data) VALUES ('{sanitized}');\n")

                # Process nuclear plants
                if os.path.exists(nuclear_file):
                    with open(nuclear_file, 'r', encoding='utf-8') as f:
                        for line in f:
                            sanitized = line.strip().replace("'", "''")[:500]
                            if sanitized:
                                out.write(f"INSERT INTO power_plants (raw_data) VALUES ('{sanitized}');\n")

            return output_file

        create_plant_persist_sql_query = PythonOperator(
            task_id='create_plant_persist_sql_query',
            python_callable=create_plant_sql
        )

        # Task: store_plants_in_postgres - Insert plant data into PostgreSQL
        def store_plants_in_postgres(**context):
            sql_file = os.path.join(SQL_DIR, 'tmp', 'plant_insert.sql')

            postgres_hook = PostgresHook(postgres_conn_id='postgres_default')

            with open(sql_file, 'r', encoding='utf-8') as f:
                sql_content = f.read()

            statements = [s.strip() for s in sql_content.split(';') if s.strip()]
            for statement in statements:
                if statement:
                    postgres_hook.run(statement)

            return "Plants stored in PostgreSQL"

        store_plants_in_postgres = PythonOperator(
            task_id='store_plants_in_postgres',
            python_callable=store_plants_in_postgres
        )

        # Staging pipeline dependencies
        staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]

        # Nuclear/Thermal/Power plants path
        import_nuclear_clean_data >> import_thermal_clean_data >> create_power_plants_table
        create_power_plants_table >> create_plant_persist_sql_query >> store_plants_in_postgres >> staging_end

        # Death data path
        create_death_table >> load_data_from_ingestion >> cleanse_death_data >> death_emptiness_check
        death_emptiness_check >> [staging_end, store_deaths_in_postgres]
        store_deaths_in_postgres >> clean_tmp_death_files >> staging_end

    # ==================== TOP-LEVEL DEPENDENCIES ====================
    start_global >> ingestion_group
    ingestion_group >> staging_group
    staging_group >> end_global