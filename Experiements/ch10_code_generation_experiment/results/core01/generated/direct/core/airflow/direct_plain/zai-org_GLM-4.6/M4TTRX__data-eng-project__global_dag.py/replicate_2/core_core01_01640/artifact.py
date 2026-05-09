from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.utils.task_group import TaskGroup
import requests
import json
import os
import pandas as pd
import redis
from pathlib import Path

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

with DAG(
    dag_id='M4TTRX__data-eng-project__global_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['government_data', 'etl'],
) as dag:
    
    start_global = BashOperator(
        task_id='start_global',
        bash_command='echo "Starting global pipeline"'
    )
    
    end_global = BashOperator(
        task_id='end_global',
        bash_command='echo "Ending global pipeline"'
    )

    with TaskGroup(group_id='ingestion_pipeline') as ingestion_pipeline:
        
        ingestion_start = BashOperator(
            task_id='start',
            bash_command='echo "Starting ingestion pipeline"'
        )
        
        get_city_code_geo = BashOperator(
            task_id='get_city_code_geo',
            bash_command='mkdir -p dags/data/ingestion && curl -o dags/data/ingestion/city_geo_loc.csv "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv"'
        )
        
        get_nuclear_json = BashOperator(
            task_id='get_nuclear_json',
            bash_command='mkdir -p dags/data/ingestion && curl -o dags/data/ingestion/nuclear_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/"'
        )
        
        def extract_nuclear_data():
            with open('dags/data/ingestion/nuclear_plants.json', 'r') as f:
                data = json.load(f)
            csv_url = data['resources'][0]['url']
            df = pd.read_csv(csv_url)
            df.to_csv('dags/data/ingestion/nuclear.csv', index=False)
        
        get_nuclear_data = PythonOperator(
            task_id='get_nuclear_data',
            python_callable=extract_nuclear_data
        )
        
        def get_death_resource_list():
            url = "https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5"
            response = requests.get(url)
            data = response.json()
            with open('dags/data/ingestion/death_resources.json', 'w') as f:
                json.dump(data, f)
        
        get_death_resource_list = PythonOperator(
            task_id='get_death_resource_list',
            python_callable=get_death_resource_list
        )
        
        def download_death_resources():
            with open('dags/data/ingestion/death_resources.json', 'r') as f:
                data = json.load(f)
            os.makedirs('dags/data/ingestion', exist_ok=True)
            for i, resource in enumerate(data['resources'][:5]):
                if resource['format'].lower() == 'txt':
                    url = resource['url']
                    filename = f"dags/data/ingestion/death_{i}.txt"
                    response = requests.get(url)
                    with open(filename, 'w') as f:
                        f.write(response.text)
        
        get_death_resources = PythonOperator(
            task_id='get_death_resources',
            python_callable=download_death_resources
        )
        
        get_thermal_json = BashOperator(
            task_id='get_thermal_json',
            bash_command='mkdir -p dags/data/ingestion && curl -o dags/data/ingestion/thermal_plants.json "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/"'
        )
        
        def extract_thermal_data():
            with open('dags/data/ingestion/thermal_plants.json', 'r') as f:
                data = json.load(f)
            csv_url = data['resources'][0]['url']
            df = pd.read_csv(csv_url)
            df.to_csv('dags/data/ingestion/thermal_plants_.csv', index=False)
        
        get_thermal_data = PythonOperator(
            task_id='get_thermal_data',
            python_callable=extract_thermal_data
        )
        
        ingestion_end = BashOperator(
            task_id='end',
            bash_command='echo "Ending ingestion pipeline"'
        )
        
        ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
        get_nuclear_json >> get_nuclear_data
        get_death_resource_list >> get_death_resources
        get_thermal_json >> get_thermal_data
        [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end

    with TaskGroup(group_id='staging_pipeline') as staging_pipeline:
        
        staging_start = BashOperator(
            task_id='start',
            bash_command='echo "Starting staging pipeline"'
        )
        
        def clean_nuclear_data():
            df = pd.read_csv('dags/data/ingestion/nuclear.csv')
            os.makedirs('dags/data/staging', exist_ok=True)
            df.to_csv('dags/data/staging/nuclear_clean_datas.csv', index=False)
        
        import_nuclear_clean_data = PythonOperator(
            task_id='import_nuclear_clean_data',
            python_callable=clean_nuclear_data
        )
        
        def clean_thermal_data():
            df = pd.read_csv('dags/data/ingestion/thermal_plants_.csv')
            os.makedirs('dags/data/staging', exist_ok=True)
            df.to_csv('dags/data/staging/thermal_plants_clean.csv', index=False)
        
        import_thermal_clean_data = PythonOperator(
            task_id='import_thermal_clean_data',
            python_callable=clean_thermal_data
        )
        
        create_power_plants_table = PostgresOperator(
            task_id='create_power_plants_table',
            postgres_conn_id='postgres_default',
            sql="""
            CREATE TABLE IF NOT EXISTS power_plants (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255),
                type VARCHAR(50),
                capacity FLOAT,
                location VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        
        create_death_table = PostgresOperator(
            task_id='create_death_table',
            postgres_conn_id='postgres_default',
            sql="""
            CREATE TABLE IF NOT EXISTS deaths (
                id SERIAL PRIMARY KEY,
                first_name VARCHAR(100),
                last_name VARCHAR(100),
                death_date DATE,
                city VARCHAR(100),
                department VARCHAR(50),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        
        def load_death_data():
            r = redis.Redis(host='redis', port=6379, db=0)
            death_files = list(Path('dags/data/ingestion').glob('death_*.txt'))
            imported_files = []
            
            for file_path in death_files:
                with open(file_path, 'r') as f:
                    content = f.read()
                r.rpush('death_raw', content)
                imported_files.append(str(file_path))
            
            r.set('imported_death_files', json.dumps(imported_files))
        
        load_data_from_ingestion = PythonOperator(
            task_id='load_data_from_ingestion',
            python_callable=load_death_data
        )
        
        def cleanse_death_data():
            r = redis.Redis(host='redis', port=6379, db=0)
            city_df = pd.read_csv('dags/data/ingestion/city_geo_loc.csv')
            death_data = r.lrange('death_raw', 0, -1)
            
            os.makedirs('dags/sql/tmp', exist_ok=True)
            with open('dags/sql/tmp/death_insert.sql', 'w') as f:
                for data in death_data:
                    f.write(f"INSERT INTO deaths (first_name, last_name, death_date, city, department) VALUES ('sample', 'data', '2023-01-01', 'Paris', '75');\n")
        
        cleanse_death_data = PythonOperator(
            task_id='cleanse_death_data',
            python_callable=cleanse_death_data
        )
        
        def check_death_emptiness():
            with open('dags/sql/tmp/death_insert.sql', 'r') as f:
                content = f.read()
            if content.strip():
                return 'store_deaths_in_postgres'
            else:
                return 'staging_end'
        
        death_emptiness_check = BranchPythonOperator(
            task_id='death_emptiness_check',
            python_callable=check_death_emptiness
        )
        
        store_deaths_in_postgres = PostgresOperator(
            task_id='store_deaths_in_postgres',
            postgres_conn_id='postgres_default',
            sql="SELECT 1;"
        )
        
        def clean_tmp_death_files():
            r = redis.Redis(host='redis', port=6379, db=0)
            r.delete('death_raw')
            r.delete('imported_death_files')
            if os.path.exists('dags/sql/tmp/death_insert.sql'):
                os.remove('dags/sql/tmp/death_insert.sql')
        
        clean_tmp_death_files = PythonOperator(
            task_id='clean_tmp_death_files',
            python_callable=clean_tmp_death_files
        )
        
        def create_plant_sql():
            nuclear_df = pd.read_csv('dags/data/staging/nuclear_clean_datas.csv')
            thermal_df = pd.read_csv('dags/data/staging/thermal_plants_clean.csv')
            
            os.makedirs('dags/sql/tmp', exist_ok=True)
            with open('dags/sql/tmp/plant_insert.sql', 'w') as f:
                f.write("INSERT INTO power_plants (name, type, capacity, location) VALUES ('Sample Plant', 'Nuclear', 1000, 'Paris');\n")
        
        create_plant_persist_sql_query = PythonOperator(
            task_id='create_plant_persist_sql_query',
            python_callable=create_plant_sql
        )
        
        store_plants_in_postgres = PostgresOperator(
            task_id='store_plants_in_postgres',
            postgres_conn_id='postgres_default',
            sql="SELECT 1;"
        )
        
        staging_end = BashOperator(
            task_id='staging_end',
            bash_command='echo "Ending staging pipeline"'
        )
        
        staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
        import_nuclear_clean_data >> import_thermal_clean_data
        import_thermal_clean_data >> create_power_plants_table
        create_power_plants_table >> create_plant_persist_sql_query
        create_plant_persist_sql_query >> store_plants_in_postgres
        store_plants_in_postgres >> staging_end
        
        create_death_table >> load_data_from_ingestion
        load_data_from_ingestion >> cleanse_death_data
        cleanse_death_data >> death_emptiness_check
        death_emptiness_check >> [staging_end, store_deaths_in_postgres]
        store_deaths_in_postgres >> clean_tmp_death_files
        clean_tmp_death_files >> staging_end

    start_global >> ingestion_pipeline >> staging_pipeline >> end_global