from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup
from airflow.operators.branch import BranchPythonOperator
import os
import json
import redis
import requests
import csv
import glob


# Default arguments
default_args = {
    'owner': 'data-eng',
    'retries': 1,
    'retry_delay': 10,
}

# DAG definition
dag = DAG(
    dag_id='global_dag',
    default_args=default_args,
    description='Government Data Integration Pipeline',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2023, 1, 1),
    tags=['government_data', 'staged_etl'],
)


# Helper functions for Python callables

def extract_csv_from_json(json_path, output_csv_path, resource_key='resources'):
    with open(json_path, 'r') as f:
        data = json.load(f)
    # Assume first resource with format 'csv'
    csv_url = None
    for r in data.get(resource_key, []):
        if r.get('format', '').lower() == 'csv':
            csv_url = r.get('url')
            break
    if not csv_url:
        raise ValueError(f"No CSV resource found in {json_path}")
    response = requests.get(csv_url)
    response.raise_for_status()
    with open(output_csv_path, 'wb') as f:
        f.write(response.content)


def get_death_resource_list(**context):
    url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
    response = requests.get(url)
    response.raise_for_status()
    output_path = 'dags/data/ingestion/death_resources.json'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(response.json(), f)


def get_death_resources(**context):
    max_resource = 5
    input_path = 'dags/data/ingestion/death_resources.json'
    with open(input_path, 'r') as f:
        data = json.load(f)
    resources = data.get('resources', [])
    count = 0
    os.makedirs('dags/data/ingestion', exist_ok=True)
    for r in resources:
        if count >= max_resource:
            break
        if r.get('format', '').lower() == 'txt':
            url = r.get('url')
            if not url:
                continue
            try:
                resp = requests.get(url)
                resp.raise_for_status()
                filename = f"death_{count}.txt"
                with open(f'dags/data/ingestion/{filename}', 'wb') as f:
                    f.write(resp.content)
                count += 1
            except Exception as e:
                print(f"Failed to download {url}: {e}")


def import_nuclear_clean_data(**context):
    input_path = 'dags/data/ingestion/nuclear.csv'
    output_path = 'dags/data/staging/nuclear_clean_datas.csv'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    # Placeholder cleaning logic
    with open(input_path, 'r') as fin, open(output_path, 'w') as fout:
        reader = csv.reader(fin)
        writer = csv.writer(fout)
        headers = next(reader)
        writer.writerow(headers)
        for row in reader:
            writer.writerow(row)


def import_thermal_clean_data(**context):
    input_path = 'dags/data/ingestion/thermal_plants_.csv'
    output_path = 'dags/data/staging/thermal_plants_clean.csv'
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(input_path, 'r') as fin, open(output_path, 'w') as fout:
        reader = csv.reader(fin)
        writer = csv.writer(fout)
        headers = next(reader)
        writer.writerow(headers)
        for row in reader:
            writer.writerow(row)


def load_data_from_ingestion(**context):
    r = redis.Redis(host='redis', port=6379, decode_responses=True)
    death_files = glob.glob('dags/data/ingestion/death_*.txt')
    imported_files = set()
    for f in death_files:
        with open(f, 'r') as fin:
            content = fin.read()
        key = f"death_raw:{os.path.basename(f)}"
        r.set(key, content)
        imported_files.add(os.path.basename(f))
    r.set('imported_death_files', json.dumps(list(imported_files)))


def cleanse_death_data(**context):
    r = redis.Redis(host='redis', port=6379, decode_responses=True)
    imported_files = json.loads(r.get('imported_death_files'))
    city_geo_path = 'dags/data/ingestion/city_geo_loc.csv'
    city_map = {}
    with open(city_geo_path, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            city_map[row.get('city_code')] = row

    sql_lines = []
    for fname in imported_files:
        key = f"death_raw:{fname}"
        content = r.get(key)
        if not content:
            continue
        # Simplified parsing
        lines = content.strip().split('\n')
        for line in lines:
            parts = line.split('|')
            if len(parts) >= 3:
                city_code = parts[2]
                city_info = city_map.get(city_code, {})
                sql_lines.append(
                    f"INSERT INTO deaths (name, date, city_code, region) "
                    f"VALUES ('{parts[0]}', '{parts[1]}', '{city_code}', '{city_info.get('region', '')}');"
                )

    os.makedirs('dags/sql/tmp', exist_ok=True)
    with open('dags/sql/tmp/death_insert.sql', 'w') as f:
        f.write('\n'.join(sql_lines))


def death_emptiness_check(**context):
    sql_path = 'dags/sql/tmp/death_insert.sql'
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return 'staging_pipeline.store_deaths_in_postgres'
    else:
        return 'staging_pipeline.clean_tmp_death_files'


def clean_tmp_death_files(**context):
    r = redis.Redis(host='redis', port=6379)
    imported_files = json.loads(r.get('imported_death_files'))
    for fname in imported_files:
        r.delete(f"death_raw:{fname}")
    r.delete('imported_death_files')
    if os.path.exists('dags/sql/tmp/death_insert.sql'):
        os.remove('dags/sql/tmp/death_insert.sql')


def create_plant_persist_sql_query(**context):
    nuclear_path = 'dags/data/staging/nuclear_clean_datas.csv'
    thermal_path = 'dags/data/staging/thermal_plants_clean.csv'
    sql_lines = []
    for path in [nuclear_path, thermal_path]:
        if not os.path.exists(path):
            continue
        with open(path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                plant_type = 'nuclear' if 'nuclear' in path else 'thermal'
                name = row.get('name', '').replace("'", "''")
                capacity = row.get('capacity', '0')
                sql_lines.append(
                    f"INSERT INTO power_plants (name, type, capacity) "
                    f"VALUES ('{name}', '{plant_type}', {capacity});"
                )
    os.makedirs('dags/sql/tmp', exist_ok=True)
    with open('dags/sql/tmp/plant_insert.sql', 'w') as f:
        f.write('\n'.join(sql_lines))


# Top-level DAG structure
with dag:
    start_global = EmptyOperator(task_id='start_global')
    end_global = EmptyOperator(task_id='end_global')

    # Ingestion Pipeline TaskGroup
    with TaskGroup('ingestion_pipeline') as ingestion_pipeline:
        ingestion_start = EmptyOperator(task_id='start')

        get_city_code_geo = BashOperator(
            task_id='get_city_code_geo',
            bash_command='mkdir -p dags/data/ingestion && '
                         'curl -s "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv" '
                         '> dags/data/ingestion/city_geo_loc.csv'
        )

        get_nuclear_json = BashOperator(
            task_id='get_nuclear_json',
            bash_command='mkdir -p dags/data/ingestion && '
                         'curl -s "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/" '
                         '> dags/data/ingestion/nuclear_plants.json'
        )

        get_nuclear_data = PythonOperator(
            task_id='get_nuclear_data',
            python_callable=extract_csv_from_json,
            op_kwargs={
                'json_path': 'dags/data/ingestion/nuclear_plants.json',
                'output_csv_path': 'dags/data/ingestion/nuclear.csv'
            }
        )

        get_death_resource_list = PythonOperator(
            task_id='get_death_resource_list',
            python_callable=get_death_resource_list
        )

        get_death_resources = PythonOperator(
            task_id='get_death_resources',
            python_callable=get_death_resources
        )

        get_thermal_json = BashOperator(
            task_id='get_thermal_json',
            bash_command='mkdir -p dags/data/ingestion && '
                         'curl -s "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/" '
                         '> dags/data/ingestion/thermal_plants.json'
        )

        get_thermal_data = PythonOperator(
            task_id='get_thermal_data',
            python_callable=extract_csv_from_json,
            op_kwargs={
                'json_path': 'dags/data/ingestion/thermal_plants.json',
                'output_csv_path': 'dags/data/ingestion/thermal_plants_.csv'
            }
        )

        ingestion_end = EmptyOperator(task_id='end')

        # Ingestion dependencies
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data
        get_death_resource_list >> get_death_resources
        get_thermal_json >> get_thermal_data
        [get_city_code_geo, get_nuclear_data, get_death_resources, get_thermal_data] >> ingestion_end

    # Staging Pipeline TaskGroup
    with TaskGroup('staging_pipeline') as staging_pipeline:
        staging_start = EmptyOperator(task_id='start')

        import_nuclear_clean_data_task = PythonOperator(
            task_id='import_nuclear_clean_data',
            python_callable=import_nuclear_clean_data
        )

        import_thermal_clean_data_task = PythonOperator(
            task_id='import_thermal_clean_data',
            python_callable=import_thermal_clean_data
        )

        create_power_plants_table = PostgresOperator(
            task_id='create_power_plants_table',
            postgres_conn_id='postgres_default',
            sql='dags/sql/create_power_plant_table.sql'
        )

        create_death_table = PostgresOperator(
            task_id='create_death_table',
            postgres_conn_id='postgres_default',
            sql='dags/sql/create_death_table.sql'
        )

        load_data_from_ingestion_task = PythonOperator(
            task_id='load_data_from_ingestion',
            python_callable=load_data_from_ingestion
        )

        cleanse_death_data_task = PythonOperator(
            task_id='cleanse_death_data',
            python_callable=cleanse_death_data
        )

        death_emptiness_check_task = BranchPythonOperator(
            task_id='death_emptiness_check',
            python_callable=death_emptiness_check
        )

        store_deaths_in_postgres = PostgresOperator(
            task_id='store_deaths_in_postgres',
            postgres_conn_id='postgres_default',
            sql='dags/sql/tmp/death_insert.sql'
        )

        clean_tmp_death_files_task = PythonOperator(
            task_id='clean_tmp_death_files',
            python_callable=clean_tmp_death_files
        )

        create_plant_persist_sql_query_task = PythonOperator(
            task_id='create_plant_persist_sql_query',
            python_callable=create_plant_persist_sql_query
        )

        store_plants_in_postgres = PostgresOperator(
            task_id='store_plants_in_postgres',
            postgres_conn_id='postgres_default',
            sql='dags/sql/tmp/plant_insert.sql'
        )

        staging_end = EmptyOperator(
            task_id='staging_end',
            trigger_rule='none_failed_min_one_success'
        )

        # Staging dependencies
        staging_start >> [import_nuclear_clean_data_task, import_thermal_clean_data_task, create_power_plants_table, create_death_table]
        create_death_table >> load_data_from_ingestion_task
        load_data_from_ingestion_task >> cleanse_death_data_task
        cleanse_death_data_task >> death_emptiness_check_task
        death_emptiness_check_task >> [store_deaths_in_postgres, clean_tmp_death_files_task]
        store_deaths_in_postgres >> clean_tmp_death_files_task
        clean_tmp_death_files_task >> staging_end

        import_nuclear_clean_data_task >> import_thermal_clean_data_task
        import_thermal_clean_data_task >> create_power_plants_table
        create_power_plants_table >> create_plant_persist_sql_query_task
        create_plant_persist_sql_query_task >> store_plants_in_postgres
        store_plants_in_postgres >> staging_end

    # Top-level dependencies
    start_global >> ingestion_pipeline >> staging_pipeline >> end_global