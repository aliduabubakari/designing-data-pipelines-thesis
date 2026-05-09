from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.empty import EmptyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# --- Python Callables for Ingestion ---

def get_nuclear_data_callable():
    # Logic to extract nuclear plant CSV from nuclear_plants.json
    print("Extracting nuclear plant CSV data from metadata...")
    # Implementation would read dags/data/ingestion/nuclear_plants.json 
    # and write to dags/data/ingestion/nuclear.csv

def get_death_resource_list_callable():
    # Logic to fetch death-data resource list from API
    print("Fetching death-data resource list...")
    # Implementation would request https://www.data.gouv.fr/api/1/datasets/5de8f397634f4164071119c5
    # and write to dags/data/ingestion/death_resources.json

def get_death_resources_callable():
    # Logic to download death-data files (max 5)
    print("Downloading death-data files...")
    # Implementation would read dags/data/ingestion/death_resources.json
    # and save files to dags/data/ingestion/death_*.txt

def get_thermal_data_callable():
    # Logic to extract thermal plant CSV from thermal_plants.json
    print("Extracting thermal plant CSV data from metadata...")
    # Implementation would read dags/data/ingestion/thermal_plants.json
    # and write to dags/data/ingestion/thermal_plants_.csv

# --- Python Callables for Staging ---

def import_nuclear_clean_data_callable():
    print("Cleaning and transforming nuclear plant data...")
    # Read dags/data/ingestion/nuclear.csv -> write dags/data/staging/nuclear_clean_datas.csv

def import_thermal_clean_data_callable():
    print("Cleaning and transforming thermal plant data...")
    # Read dags/data/ingestion/thermal_plants_.csv -> write dags/data/staging/thermal_plants_clean.csv

def load_data_from_ingestion_callable():
    print("Loading death-data files into Redis...")
    # Read dags/data/ingestion/death_*.txt -> update redis_key:death_raw and imported_death_files

def cleanse_death_data_callable():
    print("Processing raw death data and generating SQL...")
    # Read redis_key:death_raw and dags/data/ingestion/city_geo_loc.csv -> write dags/sql/tmp/death_insert.sql

def death_emptiness_check_callable():
    # Check if the generated SQL file is empty or contains data
    sql_path = 'dags/sql/tmp/death_insert.sql'
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return 'staging_pipeline.store_deaths_in_postgres'
    return 'staging_pipeline.staging_end'

def clean_tmp_death_files_callable():
    print("Cleaning temporary death-data artifacts...")
    # Clear redis_key:death_raw and delete dags/sql/tmp/death_insert.sql

def create_plant_persist_sql_query_callable():
    print("Generating SQL insertion statements for plant data...")
    # Read dags/data/staging/thermal_plants_clean.csv and nuclear_clean_datas.csv -> write dags/sql/tmp/plant_insert.sql

with DAG(
    dag_id='global_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['government_data', 'staged_etl'],
) as dag:

    # --- Global Markers ---
    start_global = EmptyOperator(task_id='start_global')
    end_global = EmptyOperator(task_id='end_global')

    # --- Ingestion Pipeline ---
    ingestion_start = EmptyOperator(task_id='ingestion_pipeline.start')
    
    get_city_code_geo = BashOperator(
        task_id='ingestion_pipeline.get_city_code_geo',
        bash_command='curl -o dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv'
    )
    
    get_nuclear_json = BashOperator(
        task_id='ingestion_pipeline.get_nuclear_json',
        bash_command='curl -o dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/'
    )
    
    get_nuclear_data = PythonOperator(
        task_id='ingestion_pipeline.get_nuclear_data',
        python_callable=get_nuclear_data_callable
    )
    
    get_death_resource_list = PythonOperator(
        task_id='ingestion_pipeline.get_death_resource_list',
        python_callable=get_death_resource_list_callable
    )
    
    get_death_resources = PythonOperator(
        task_id='ingestion_pipeline.get_death_resources',
        python_callable=get_death_resources_callable
    )
    
    get_thermal_json = BashOperator(
        task_id='ingestion_pipeline.get_thermal_json',
        bash_command='curl -o dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/'
    )
    
    get_thermal_data = PythonOperator(
        task_id='ingestion_pipeline.get_thermal_data',
        python_callable=get_thermal_data_callable
    )
    
    ingestion_end = EmptyOperator(task_id='ingestion_pipeline.end')

    # Ingestion Dependencies
    start_global >> ingestion_start
    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
    get_nuclear_json >> get_nuclear_data >> ingestion_end
    get_death_resource_list >> get_death_resources >> ingestion_end
    get_thermal_json >> get_thermal_data >> ingestion_end
    get_city_code_geo >> ingestion_end

    # --- Staging Pipeline ---
    staging_start = EmptyOperator(task_id='staging_pipeline.start')
    
    import_nuclear_clean = PythonOperator(
        task_id='staging_pipeline.import_nuclear_clean_data',
        python_callable=import_nuclear_clean_data_callable
    )
    
    import_thermal_clean = PythonOperator(
        task_id='staging_pipeline.import_thermal_clean_data',
        python_callable=import_thermal_clean_data_callable
    )
    
    create_power_plants_table = PostgresOperator(
        task_id='staging_pipeline.create_power_plants_table',
        postgres_conn_id='postgres_default',
        sql='dags/sql/create_power_plant_table.sql'
    )
    
    create_death_table = PostgresOperator(
        task_id='staging_pipeline.create_death_table',
        postgres_conn_id='postgres_default',
        sql='dags/sql/create_death_table.sql'
    )
    
    load_death_data = PythonOperator(
        task_id='staging_pipeline.load_data_from_ingestion',
        python_callable=load_data_from_ingestion_callable
    )
    
    cleanse_death_data = PythonOperator(
        task_id='staging_pipeline.cleanse_death_data',
        python_callable=cleanse_death_data_callable
    )
    
    death_emptiness_check = BranchPythonOperator(
        task_id='staging_pipeline.death_emptiness_check',
        python_callable=death_emptiness_check_callable
    )
    
    store_deaths_in_postgres = PostgresOperator(
        task_id='staging_pipeline.store_deaths_in_postgres',
        postgres_conn_id='postgres_default',
        sql='dags/sql/tmp/death_insert.sql'
    )
    
    clean_tmp_death_files = PythonOperator(
        task_id='staging_pipeline.clean_tmp_death_files',
        python_callable=clean_tmp_death_files_callable
    )
    
    create_plant_sql = PythonOperator(
        task_id='staging_pipeline.create_plant_persist_sql_query',
        python_callable=create_plant_persist_sql_query_callable
    )
    
    store_plants_in_postgres = PostgresOperator(
        task_id='staging_pipeline.store_plants_in_postgres',
        postgres_conn_id='postgres_default',
        sql='dags/sql/tmp/plant_insert.sql'
    )
    
    staging_end = EmptyOperator(
        task_id='staging_pipeline.staging_end',
        trigger_rule='none_failed_min_one_success'
    )

    # Staging Dependencies
    ingestion_end >> staging_start
    
    # Power Plant Path
    staging_start >> import_nuclear_clean >> import_thermal_clean >> create_power_plants_table >> create_plant_sql >> store_plants_in_postgres >> staging_end
    
    # Death Data Path
    staging_start >> create_death_table >> load_death_data >> cleanse_death_data >> death_emptiness_check
    death_emptiness_check >> store_deaths_in_postgres >> clean_tmp_death_files >> staging_end
    death_emptiness_check >> staging_end

    # Final Global Link
    staging_end >> end_global