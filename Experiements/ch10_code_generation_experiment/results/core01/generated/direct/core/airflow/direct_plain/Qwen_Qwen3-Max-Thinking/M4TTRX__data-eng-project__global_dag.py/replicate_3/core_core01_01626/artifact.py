from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.branch import BranchPythonOperator
import os
import json
import requests
import csv
import redis


# Default arguments for the DAG
default_args = {
    'owner': 'data-eng-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# Define the DAG
with DAG(
    'global_dag',
    default_args=default_args,
    description='Government Data Integration Pipeline',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['government_data', 'staged_etl'],
) as dag:

    # Top-level start and end
    start_global = DummyOperator(task_id='start_global')
    end_global = DummyOperator(task_id='end_global')

    # =============== INGESTION PIPELINE ===============

    ingestion_start = DummyOperator(task_id='ingestion_pipeline_start')
    ingestion_end = DummyOperator(task_id='ingestion_pipeline_end')

    # Task: get_city_code_geo
    get_city_code_geo = BashOperator(
        task_id='ingestion_pipeline_get_city_code_geo',
        bash_command='curl -s "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv" > dags/data/ingestion/city_geo_loc.csv',
    )

    # Task: get_nuclear_json
    get_nuclear_json = BashOperator(
        task_id='ingestion_pipeline_get_nuclear_json',
        bash_command='curl -s "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/" > dags/data/ingestion/nuclear_plants.json',
    )

    # Task: get_thermal_json
    get_thermal_json = BashOperator(
        task_id='ingestion_pipeline_get_thermal_json',
        bash_command='curl -s "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/" > dags/data/ingestion/thermal_plants.json',
    )

    # Task: get_death_resource_list
    def fetch_death_resource_list(**context):
        url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        os.makedirs('dags/data/ingestion', exist_ok=True)
        with open('dags/data/ingestion/death_resources.json', 'w') as f:
            json.dump(data, f)

    get_death_resource_list = PythonOperator(
        task_id='ingestion_pipeline_get_death_resource_list',
        python_callable=fetch_death_resource_list,
    )

    # Task: get_nuclear_data
    def extract_nuclear_data(**context):
        with open('dags/data/ingestion/nuclear_plants.json', 'r') as f:
            data = json.load(f)
        # Assume first resource is the CSV
        csv_url = None
        for resource in data.get('resources', []):
            if resource.get('format', '').lower() == 'csv':
                csv_url = resource['url']
                break
        if not csv_url:
            raise ValueError("No CSV resource found in nuclear dataset")
        response = requests.get(csv_url)
        response.raise_for_status()
        os.makedirs('dags/data/ingestion', exist_ok=True)
        with open('dags/data/ingestion/nuclear.csv', 'wb') as f:
            f.write(response.content)

    get_nuclear_data = PythonOperator(
        task_id='ingestion_pipeline_get_nuclear_data',
        python_callable=extract_nuclear_data,
    )

    # Task: get_thermal_data
    def extract_thermal_data(**context):
        with open('dags/data/ingestion/thermal_plants.json', 'r') as f:
            data = json.load(f)
        csv_url = None
        for resource in data.get('resources', []):
            if resource.get('format', '').lower() == 'csv':
                csv_url = resource['url']
                break
        if not csv_url:
            raise ValueError("No CSV resource found in thermal dataset")
        response = requests.get(csv_url)
        response.raise_for_status()
        os.makedirs('dags/data/ingestion', exist_ok=True)
        with open('dags/data/ingestion/thermal_plants_.csv', 'wb') as f:
            f.write(response.content)

    get_thermal_data = PythonOperator(
        task_id='ingestion_pipeline_get_thermal_data',
        python_callable=extract_thermal_data,
    )

    # Task: get_death_resources
    def download_death_resources(**context):
        max_resource = 5
        with open('dags/data/ingestion/death_resources.json', 'r') as f:
            data = json.load(f)
        resources = data.get('resources', [])
        os.makedirs('dags/data/ingestion', exist_ok=True)
        count = 0
        for resource in resources:
            if count >= max_resource:
                break
            if resource.get('format', '').lower() == 'txt':
                url = resource['url']
                filename = f"death_{count}.txt"
                response = requests.get(url)
                response.raise_for_status()
                with open(f'dags/data/ingestion/{filename}', 'wb') as f:
                    f.write(response.content)
                count += 1

    get_death_resources = PythonOperator(
        task_id='ingestion_pipeline_get_death_resources',
        python_callable=download_death_resources,
    )

    # =============== STAGING PIPELINE ===============

    staging_start = DummyOperator(task_id='staging_pipeline_start')
    staging_end = DummyOperator(task_id='staging_pipeline_end')

    # Task: import_nuclear_clean_data
    def clean_nuclear_data(**context):
        os.makedirs('dags/data/staging', exist_ok=True)
        with open('dags/data/ingestion/nuclear.csv', 'r') as infile, \
             open('dags/data/staging/nuclear_clean_datas.csv', 'w') as outfile:
            reader = csv.reader(infile)
            writer = csv.writer(outfile)
            headers = next(reader)
            writer.writerow(headers)
            for row in reader:
                # Simple cleaning: skip empty rows
                if any(field.strip() for field in row):
                    writer.writerow(row)

    import_nuclear_clean_data = PythonOperator(
        task_id='staging_pipeline_import_nuclear_clean_data',
        python_callable=clean_nuclear_data,
    )

    # Task: import_thermal_clean_data
    def clean_thermal_data(**context):
        os.makedirs('dags/data/staging', exist_ok=True)
        with open('dags/data/ingestion/thermal_plants_.csv', 'r') as infile, \
             open('dags/data/staging/thermal_plants_clean.csv', 'w') as outfile:
            reader = csv.reader(infile)
            writer = csv.writer(outfile)
            headers = next(reader)
            writer.writerow(headers)
            for row in reader:
                if any(field.strip() for field in row):
                    writer.writerow(row)

    import_thermal_clean_data = PythonOperator(
        task_id='staging_pipeline_import_thermal_clean_data',
        python_callable=clean_thermal_data,
    )

    # Task: create_power_plants_table
    create_power_plants_table = PostgresOperator(
        task_id='staging_pipeline_create_power_plants_table',
        postgres_conn_id='postgres_default',
        sql='dags/sql/create_power_plant_table.sql',
    )

    # Task: create_death_table
    create_death_table = PostgresOperator(
        task_id='staging_pipeline_create_death_table',
        postgres_conn_id='postgres_default',
        sql='dags/sql/create_death_table.sql',
    )

    # Task: load_data_from_ingestion
    def load_death_data_to_redis(**context):
        r = redis.Redis(host='redis', port=6379, db=0)
        death_files = [f for f in os.listdir('dags/data/ingestion') if f.startswith('death_') and f.endswith('.txt')]
        imported_files = set()
        for filename in death_files:
            with open(f'dags/data/ingestion/{filename}', 'r') as f:
                content = f.read()
            r.rpush('death_raw', content)
            imported_files.add(filename)
        r.set('imported_death_files', json.dumps(list(imported_files)))

    load_data_from_ingestion = PythonOperator(
        task_id='staging_pipeline_load_data_from_ingestion',
        python_callable=load_death_data_to_redis,
    )

    # Task: cleanse_death_data
    def generate_death_sql(**context):
        r = redis.Redis(host='redis', port=6379, db=0)
        death_raw_list = r.lrange('death_raw', 0, -1)
        # Load city geo data
        city_geo = {}
        with open('dags/data/ingestion/city_geo_loc.csv', 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                city_geo[row['Code_commune_INSEE']] = row

        os.makedirs('dags/sql/tmp', exist_ok=True)
        with open('dags/sql/tmp/death_insert.sql', 'w') as sql_file:
            sql_file.write("BEGIN;\n")
            for raw in death_raw_list:
                # Simplified parsing - real implementation would parse actual death record format
                line = raw.decode('utf-8').strip()
                if not line:
                    continue
                # Dummy parsing for example
                parts = line.split(',')
                if len(parts) < 3:
                    continue
                insee_code = parts[0]
                name = parts[1]
                date = parts[2]
                city_info = city_geo.get(insee_code, {})
                region = city_info.get('Nom_de_la_région', 'UNKNOWN')
                dept = city_info.get('Nom_du_département', 'UNKNOWN')
                sql_file.write(
                    f"INSERT INTO deaths (name, date, insee_code, region, department) "
                    f"VALUES ('{name.replace(\"'\", \"''\")}', '{date}', '{insee_code}', '{region}', '{dept}');\n"
                )
            sql_file.write("COMMIT;\n")

    cleanse_death_data = PythonOperator(
        task_id='staging_pipeline_cleanse_death_data',
        python_callable=generate_death_sql,
    )

    # Task: death_emptiness_check
    def check_death_sql_empty(**context):
        if not os.path.exists('dags/sql/tmp/death_insert.sql'):
            return 'staging_pipeline_staging_end'
        with open('dags/sql/tmp/death_insert.sql', 'r') as f:
            content = f.read().strip()
        if 'INSERT INTO' not in content:
            return 'staging_pipeline_staging_end'
        return 'staging_pipeline_store_deaths_in_postgres'

    death_emptiness_check = BranchPythonOperator(
        task_id='staging_pipeline_death_emptiness_check',
        python_callable=check_death_sql_empty,
    )

    # Task: store_deaths_in_postgres
    store_deaths_in_postgres = PostgresOperator(
        task_id='staging_pipeline_store_deaths_in_postgres',
        postgres_conn_id='postgres_default',
        sql='dags/sql/tmp/death_insert.sql',
    )

    # Task: clean_tmp_death_files
    def clean_death_tmp_files(**context):
        r = redis.Redis(host='redis', port=6379, db=0)
        r.delete('death_raw')
        r.delete('imported_death_files')
        if os.path.exists('dags/sql/tmp/death_insert.sql'):
            os.remove('dags/sql/tmp/death_insert.sql')

    clean_tmp_death_files = PythonOperator(
        task_id='staging_pipeline_clean_tmp_death_files',
        python_callable=clean_death_tmp_files,
    )

    # Task: create_plant_persist_sql_query
    def generate_plant_sql(**context):
        os.makedirs('dags/sql/tmp', exist_ok=True)
        with open('dags/sql/tmp/plant_insert.sql', 'w') as sql_file:
            sql_file.write("BEGIN;\n")
            # Nuclear plants
            with open('dags/data/staging/nuclear_clean_datas.csv', 'r') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    name = row.get('name', '').replace("'", "''")
                    type_plant = 'nuclear'
                    capacity = row.get('capacity', '0')
                    sql_file.write(
                        f"INSERT INTO power_plants (name, type, capacity_mw) "
                        f"VALUES ('{name}', '{type_plant}', {capacity});\n"
                    )
            # Thermal plants
            with open('dags/data/staging/thermal_plants_clean.csv', 'r') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    name = row.get('name', '').replace("'", "''")
                    type_plant = 'thermal'
                    capacity = row.get('capacity', '0')
                    sql_file.write(
                        f"INSERT INTO power_plants (name, type, capacity_mw) "
                        f"VALUES ('{name}', '{type_plant}', {capacity});\n"
                    )
            sql_file.write("COMMIT;\n")

    create_plant_persist_sql_query = PythonOperator(
        task_id='staging_pipeline_create_plant_persist_sql_query',
        python_callable=generate_plant_sql,
    )

    # Task: store_plants_in_postgres
    store_plants_in_postgres = PostgresOperator(
        task_id='staging_pipeline_store_plants_in_postgres',
        postgres_conn_id='postgres_default',
        sql='dags/sql/tmp/plant_insert.sql',
    )

    # =============== DEPENDENCIES ===============

    # Top-level flow
    start_global >> ingestion_start

    # Ingestion pipeline internal
    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
    get_nuclear_json >> get_nuclear_data
    get_thermal_json >> get_thermal_data
    get_death_resource_list >> get_death_resources
    [get_city_code_geo, get_nuclear_data, get_thermal_data, get_death_resources] >> ingestion_end

    # Staging pipeline start after ingestion
    ingestion_end >> staging_start

    # Staging pipeline internal
    staging_start >> [import_nuclear_clean_data, create_death_table]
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

    # Top-level end
    staging_end >> end_global