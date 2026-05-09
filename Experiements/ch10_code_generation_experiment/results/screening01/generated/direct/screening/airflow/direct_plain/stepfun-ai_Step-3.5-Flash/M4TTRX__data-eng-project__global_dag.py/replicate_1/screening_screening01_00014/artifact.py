from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.redis.hooks.redis import RedisHook
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
import os
import json
import requests
import pandas as pd
import re

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
    'email_on_failure': False,
    'email_on_retry': False,
}

# DAG definition
with DAG(
    dag_id='M4TTRX__data-eng-project__global_dag',
    default_args=default_args,
    description='Government Data Integration Pipeline',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=['government_data', 'staged_etl'],
) as dag:

    # Top-level start and end
    start_global = DummyOperator(task_id='start_global')
    end_global = DummyOperator(task_id='end_global')

    # TaskGroup: ingestion_pipeline
    with TaskGroup(group_id='ingestion_pipeline') as ingestion_pipeline:
        ingestion_start = DummyOperator(task_id='start')
        
        # Get city geographic data via shell command
        get_city_code_geo = BashOperator(
            task_id='get_city_code_geo',
            bash_command='mkdir -p {{ var.value.airflow_home }}/dags/data/ingestion && '
                         'curl -s -o {{ var.value.airflow_home }}/dags/data/ingestion/city_geo_loc.csv '
                         'https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv',
        )
        
        # Get nuclear plant metadata via shell command
        get_nuclear_json = BashOperator(
            task_id='get_nuclear_json',
            bash_command='mkdir -p {{ var.value.airflow_home }}/dags/data/ingestion && '
                         'curl -s -o {{ var.value.airflow_home }}/dags/data/ingestion/nuclear_plants.json '
                         'https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/',
        )
        
        # Get death resource list via Python callable
        def get_death_resource_list_func():
            url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
            response = requests.get(url)
            response.raise_for_status()
            data = response.json()
            os.makedirs(os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'ingestion'), exist_ok=True)
            with open(os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'ingestion', 'death_resources.json'), 'w') as f:
                json.dump(data, f)
        
        get_death_resource_list = PythonOperator(
            task_id='get_death_resource_list',
            python_callable=get_death_resource_list_func,
        )
        
        # Get thermal plant metadata via shell command
        get_thermal_json = BashOperator(
            task_id='get_thermal_json',
            bash_command='mkdir -p {{ var.value.airflow_home }}/dags/data/ingestion && '
                         'curl -s -o {{ var.value.airflow_home }}/dags/data/ingestion/thermal_plants.json '
                         'https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/',
        )
        
        # Extract nuclear plant CSV data from metadata
        def get_nuclear_data_func():
            base_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'ingestion')
            with open(os.path.join(base_path, 'nuclear_plants.json')) as f:
                data = json.load(f)
            # Find the CSV resource (typically named 'nucleaire.csv' or similar)
            csv_url = None
            for resource in data.get('resources', []):
                if resource.get('format') == 'csv' and 'nucleaire' in resource.get('title', '').lower():
                    csv_url = resource['url']
                    break
            if not csv_url:
                raise ValueError("Nuclear CSV resource not found in metadata")
            response = requests.get(csv_url)
            response.raise_for_status()
            with open(os.path.join(base_path, 'nuclear.csv'), 'wb') as f:
                f.write(response.content)
        
        get_nuclear_data = PythonOperator(
            task_id='get_nuclear_data',
            python_callable=get_nuclear_data_func,
        )
        
        # Download death-data files from resource list
        def get_death_resources_func(max_resource=5):
            base_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'ingestion')
            with open(os.path.join(base_path, 'death_resources.json')) as f:
                data = json.load(f)
            resources = data.get('resources', [])
            count = 0
            for resource in resources:
                if count >= max_resource:
                    break
                if resource.get('format') == 'txt':
                    url = resource['url']
                    title = resource.get('title', f'death_{count}')
                    # Sanitize filename
                    filename = re.sub(r'[^a-zA-Z0-9_-]', '_', title) + '.txt'
                    response = requests.get(url)
                    response.raise_for_status()
                    with open(os.path.join(base_path, filename), 'wb') as f:
                        f.write(response.content)
                    count += 1
            if count == 0:
                raise ValueError("No text resources found in death dataset")
        
        get_death_resources = PythonOperator(
            task_id='get_death_resources',
            python_callable=get_death_resources_func,
            op_kwargs={'max_resource': 5},
        )
        
        # Extract thermal plant CSV data from metadata
        def get_thermal_data_func():
            base_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'ingestion')
            with open(os.path.join(base_path, 'thermal_plants.json')) as f:
                data = json.load(f)
            # Find the CSV resource (typically named 'thermique.csv' or similar)
            csv_url = None
            for resource in data.get('resources', []):
                if resource.get('format') == 'csv' and 'thermique' in resource.get('title', '').lower():
                    csv_url = resource['url']
                    break
            if not csv_url:
                raise ValueError("Thermal CSV resource not found in metadata")
            response = requests.get(csv_url)
            response.raise_for_status()
            with open(os.path.join(base_path, 'thermal_plants_.csv'), 'wb') as f:
                f.write(response.content)
        
        get_thermal_data = PythonOperator(
            task_id='get_thermal_data',
            python_callable=get_thermal_data_func,
        )
        
        ingestion_end = DummyOperator(task_id='end')
        
        # Define ingestion dependencies
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data >> ingestion_end
        get_death_resource_list >> get_death_resources >> ingestion_end
        get_thermal_json >> get_thermal_data >> ingestion_end
        get_city_code_geo >> ingestion_end

    # TaskGroup: staging_pipeline
    with TaskGroup(group_id='staging_pipeline') as staging_pipeline:
        staging_start = DummyOperator(task_id='start')
        
        # Clean and transform nuclear plant data
        def import_nuclear_clean_data_func():
            input_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'ingestion', 'nuclear.csv')
            output_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'staging', 'nuclear_clean_datas.csv')
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            df = pd.read_csv(input_path, sep=';', dtype=str)
            # Basic cleaning: drop rows with missing key fields, standardize columns
            df = df.dropna(subset=['code_commune', 'nom_commune', 'puissance_nominale'])
            df.columns = [col.lower().strip() for col in df.columns]
            df.to_csv(output_path, index=False, sep=';')
        
        import_nuclear_clean_data = PythonOperator(
            task_id='import_nuclear_clean_data',
            python_callable=import_nuclear_clean_data_func,
        )
        
        # Clean and transform thermal plant data
        def import_thermal_clean_data_func():
            input_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'ingestion', 'thermal_plants_.csv')
            output_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'staging', 'thermal_plants_clean.csv')
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            df = pd.read_csv(input_path, sep=';', dtype=str)
            df = df.dropna(subset=['code_commune', 'nom_commune', 'puissance_nominale'])
            df.columns = [col.lower().strip() for col in df.columns]
            df.to_csv(output_path, index=False, sep=';')
        
        import_thermal_clean_data = PythonOperator(
            task_id='import_thermal_clean_data',
            python_callable=import_thermal_clean_data_func,
        )
        
        # Create power plants table
        create_power_plants_table = PostgresOperator(
            task_id='create_power_plants_table',
            postgres_conn_id='postgres_default',
            sql='dags/sql/create_power_plant_table.sql',
            autocommit=True,
        )
        
        # Create death table
        create_death_table = PostgresOperator(
            task_id='create_death_table',
            postgres_conn_id='postgres_default',
            sql='dags/sql/create_death_table.sql',
            autocommit=True,
        )
        
        # Load death-data files and track imports in Redis
        def load_data_from_ingestion_func():
            base_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'data', 'ingestion')
            redis_hook = RedisHook(redis_conn_id='redis_default')
            death_files = []
            for file in os.listdir(base_path):
                if file.startswith('death_') and file.endswith('.txt'):
                    filepath = os.path.join(base_path, file)
                    with open(filepath, 'r', encoding='utf-8') as f:
                        content = f.read()
                    death_files.append(file)
                    # Store each file's content in Redis hash or separate key? Use a hash for all
                    redis_hook.get_conn().hset('death_raw', file, content)
            # Track imported files
            redis_hook.get_conn().set('imported_death_files', json.dumps(death_files))
        
        load_data_from_ingestion = PythonOperator(
            task_id='load_data_from_ingestion',
            python_callable=load_data_from_ingestion_func,
        )
        
        # Process raw death data and generate SQL insertion statements
        def cleanse_death_data_func():
            base_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags')
            city_geo_path = os.path.join(base_path, 'data', 'ingestion', 'city_geo_loc.csv')
            sql_tmp_dir = os.path.join(base_path, 'sql', 'tmp')
            os.makedirs(sql_tmp_dir, exist_ok=True)
            sql_output_path = os.path.join(sql_tmp_dir, 'death_insert.sql')
            
            redis_hook = RedisHook(redis_conn_id='redis_default')
            death_raw = redis_hook.get_conn().hgetall('death_raw')
            city_geo = pd.read_csv(city_geo_path, dtype=str)
            
            # Process each death file and generate INSERT statements
            insert_statements = []
            for filename, content in death_raw.items():
                # Assuming death files are pipe-separated with columns: nom,prenom,date_naiss,code_commune,...
                lines = content.strip().split('\n')
                for line in lines[1:]:  # skip header
                    fields = line.split('|')
                    if len(fields) < 5:
                        continue
                    nom, prenom, date_naiss, code_commune = fields[0], fields[1], fields[2], fields[3]
                    # Lookup city code in city_geo to get department and region
                    city_match = city_geo[city_geo['code_commune'] == code_commune]
                    if not city_match.empty:
                        dept = city_match.iloc[0]['dept']
                        region = city_match.iloc[0]['region']
                    else:
                        dept = region = None
                    # Escape single quotes
                    nom = nom.replace("'", "''")
                    prenom = prenom.replace("'", "''")
                    insert_statements.append(
                        f"INSERT INTO deaths (nom, prenom, date_naiss, code_commune, dept, region) "
                        f"VALUES ('{nom}', '{prenom}', '{date_naiss}', '{code_commune}', '{dept}', '{region}');"
                    )
            
            with open(sql_output_path, 'w', encoding='utf-8') as f:
                f.write('\n'.join(insert_statements))
        
        cleanse_death_data = PythonOperator(
            task_id='cleanse_death_data',
            python_callable=cleanse_death_data_func,
        )
        
        # Decide whether death-data persistence should proceed
        def death_emptiness_check_func():
            sql_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'sql', 'tmp', 'death_insert.sql')
            if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
                return 'staging_pipeline.store_deaths_in_postgres'
            else:
                return 'staging_pipeline.staging_end'
        
        death_emptiness_check = BranchPythonOperator(
            task_id='death_emptiness_check',
            python_callable=death_emptiness_check_func,
        )
        
        # Insert death data into PostgreSQL
        store_deaths_in_postgres = PostgresOperator(
            task_id='store_deaths_in_postgres',
            postgres_conn_id='postgres_default',
            sql='dags/sql/tmp/death_insert.sql',
            autocommit=True,
        )
        
        # Clean temporary death-data artifacts
        def clean_tmp_death_files_func():
            redis_hook = RedisHook(redis_conn_id='redis_default')
            redis_conn = redis_hook.get_conn()
            # Delete Redis keys
            redis_conn.delete('death_raw', 'imported_death_files')
            # Delete SQL file
            sql_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags', 'sql', 'tmp', 'death_insert.sql')
            if os.path.exists(sql_path):
                os.remove(sql_path)
        
        clean_tmp_death_files = PythonOperator(
            task_id='clean_tmp_death_files',
            python_callable=clean_tmp_death_files_func,
            trigger_rule=TriggerRule.ONE_SUCCESS,
        )
        
        # Generate SQL insertion statements for plant data
        def create_plant_persist_sql_query_func():
            base_path = os.path.join(os.getenv('AIRFLOW_HOME', ''), 'dags')
            nuclear_clean = os.path.join(base_path, 'data', 'staging', 'nuclear_clean_datas.csv')
            thermal_clean = os.path.join(base_path, 'data', 'staging', 'thermal_plants_clean.csv')
            sql_tmp_dir = os.path.join(base_path, 'sql', 'tmp')
            os.makedirs(sql_tmp_dir, exist_ok=True)
            sql_output_path = os.path.join(sql_tmp_dir, 'plant_insert.sql')
            
            # Read and combine plant data
            nuclear_df = pd.read_csv(nuclear_clean, sep=';', dtype=str)
            thermal_df = pd.read_csv(thermal_clean, sep=';', dtype=str)
            # Add source column
            nuclear_df['source'] = 'nuclear'
            thermal_df['source'] = 'thermal'
            combined_df = pd.concat([nuclear_df, thermal_df], ignore_index=True)
            
            # Generate INSERT statements
            insert_statements = []
            for _, row in combined_df.iterrows():
                # Escape single quotes in string fields
                values = []
                for col in combined_df.columns:
                    val = str(row[col]) if pd.notnull(row[col]) else 'NULL'
                    if val != 'NULL':
                        val = val.replace("'", "''")
                        values.append(f"'{val}'")
                    else:
                        values.append('NULL')
                insert_statements.append(
                    f"INSERT INTO power_plants ({', '.join(combined_df.columns)}) "
                    f"VALUES ({', '.join(values)});"
                )
            
            with open(sql_output_path, 'w', encoding='utf-8') as f:
                f.write('\n'.join(insert_statements))
        
        create_plant_persist_sql_query = PythonOperator(
            task_id='create_plant_persist_sql_query',
            python_callable=create_plant_persist_sql_query_func,
        )
        
        # Insert plant data into PostgreSQL
        store_plants_in_postgres = PostgresOperator(
            task_id='store_plants_in_postgres',
            postgres_conn_id='postgres_default',
            sql='dags/sql/tmp/plant_insert.sql',
            autocommit=True,
        )
        
        staging_end = DummyOperator(
            task_id='staging_end',
            trigger_rule=TriggerRule.ALL_SUCCESS,
        )
        
        # Define staging dependencies
        staging_start >> [
            import_nuclear_clean_data,
            import_thermal_clean_data,
            create_power_plants_table,
            create_death_table
        ]
        
        # Plant data path (sequential)
        import_nuclear_clean_data >> import_thermal_clean_data >> create_power_plants_table
        create_power_plants_table >> create_plant_persist_sql_query >> store_plants_in_postgres >> staging_end
        
        # Death data path
        create_death_table >> load_data_from_ingestion >> cleanse_death_data >> death_emptiness_check
        death_emptiness_check >> [store_deaths_in_postgres, staging_end]
        store_deaths_in_postgres >> clean_tmp_death_files >> staging_end

    # Top-level dependencies
    start_global >> ingestion_pipeline >> staging_pipeline >> end_global