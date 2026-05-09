from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime, timedelta

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

def get_nuclear_data_func(**kwargs):
    # Logic to extract nuclear plant CSV data from metadata
    print("Extracting nuclear plant CSV data...")
    return "dags/data/ingestion/nuclear.csv"

def get_death_resources_func(**kwargs):
    # Logic to download death-data files from the resource list
    print("Downloading death-data files...")
    return "dags/data/ingestion/death_*.txt"

def get_thermal_data_func(**kwargs):
    # Logic to extract thermal plant CSV data from metadata
    print("Extracting thermal plant CSV data...")
    return "dags/data/ingestion/thermal_plants_.csv"

def import_nuclear_clean_data_func(**kwargs):
    print("Cleaning and transforming nuclear plant data...")

def import_thermal_clean_data_func(**kwargs):
    print("Cleaning and transforming thermal plant data...")

def load_data_from_ingestion_func(**kwargs):
    print("Loading death-data files and tracking in Redis...")

def cleanse_death_data_func(**kwargs):
    print("Processing raw death data and generating SQL...")

def death_emptiness_check_func(**kwargs):
    # Logic to decide whether to proceed with persistence
    # For demonstration, we assume data is present
    data_is_empty = False 
    if data_is_empty:
        return 'staging_pipeline__staging_end'
    return 'staging_pipeline__store_deaths_in_postgres'

def clean_tmp_death_files_func(**kwargs):
    print("Cleaning temporary death-data artifacts...")

def create_plant_persist_sql_query_func(**kwargs):
    print("Generating SQL insertion statements for plant data...")

with DAG(
    dag_id='M4TTRX__data-eng-project__global_dag',
    default_args=default_args,
    description='Process French government death-record and power-plant data',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['government_data', 'staged_etl'],
) as dag:

    # --- TOP LEVEL ---
    start_global = EmptyOperator(task_id='start_global')
    end_global = EmptyOperator(task_id='end_global')

    # --- INGESTION PIPELINE ---
    ingestion_start = EmptyOperator(task_id='ingestion_pipeline__start')
    ingestion_end = EmptyOperator(task_id='ingestion_pipeline__end')

    get_city_code_geo = BashOperator(
        task_id='ingestion_pipeline__get_city_code_geo',
        bash_command='curl -o dags/data/ingestion/city_geo_loc.csv https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv'
    )

    get_nuclear_json = BashOperator(
        task_id='ingestion_pipeline__get_nuclear_json',
        bash_command='curl -o dags/data/ingestion/nuclear_plants.json https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/'
    )

    get_nuclear_data = PythonOperator(
        task_id='ingestion_pipeline__get_nuclear_data',
        python_callable=get_nuclear_data_func
    )

    get_death_resource_list = PythonOperator(
        task_id='ingestion_pipeline__get_death_resource_list',
        python_callable=lambda: print("Fetching death resource list...")
    )

    get_death_resources = PythonOperator(
        task_id='ingestion_pipeline__get_death_resources',
        python_callable=get_death_resources_func
    )

    get_thermal_json = BashOperator(
        task_id='ingestion_pipeline__get_thermal_json',
        bash_command='curl -o dags/data/ingestion/thermal_plants.json https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/'
    )

    get_thermal_data = PythonOperator(
        task_id='ingestion_pipeline__get_thermal_data',
        python_callable=get_thermal_data_func
    )

    # Ingestion Dependencies
    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
    get_nuclear_json >> get_nuclear_data
    get_death_resource_list >> get_death_resources
    get_thermal_json >> get_thermal_data
    [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end

    # --- STAGING PIPELINE ---
    staging_start = EmptyOperator(task_id='staging_pipeline__start')
    staging_end = EmptyOperator(task_id='staging_pipeline__staging_end')

    import_nuclear_clean_data = PythonOperator(
        task_id='staging_pipeline__import_nuclear_clean_data',
        python_callable=import_nuclear_clean_data_func
    )

    import_thermal_clean_data = PythonOperator(
        task_id='staging_pipeline__import_thermal_clean_data',
        python_callable=import_thermal_clean_data_func
    )

    create_power_plants_table = PostgresOperator(
        task_id='staging_pipeline__create_power_plants_table',
        postgres_conn_id='postgres_default',
        sql='dags/sql/create_power_plant_table.sql'
    )

    create_death_table = PostgresOperator(
        task_id='staging_pipeline__create_death_table',
        postgres_conn_id='postgres_default',
        sql='dags/sql/create_death_table.sql'
    )

    load_data_from_ingestion = PythonOperator(
        task_id='staging_pipeline__load_data_from_ingestion',
        python_callable=load_data_from_ingestion_func
    )

    cleanse_death_data = PythonOperator(
        task_id='staging_pipeline__cleanse_death_data',
        python_callable=cleanse_death_data_func
    )

    death_emptiness_check = BranchPythonOperator(
        task_id='staging_pipeline__death_emptiness_check',
        python_callable=death_emptiness_check_func
    )

    store_deaths_in_postgres = PostgresOperator(
        task_id='staging_pipeline__store_deaths_in_postgres',
        postgres_conn_id='postgres_default',
        sql='dags/sql/tmp/death_insert.sql'
    )

    clean_tmp_death_files = PythonOperator(
        task_id='staging_pipeline__clean_tmp_death_files',
        python_callable=clean_tmp_death_files_func
    )

    create_plant_persist_sql_query = PythonOperator(
        task_id='staging_pipeline__create_plant_persist_sql_query',
        python_callable=create_plant_persist_sql_query_func
    )

    store_plants_in_postgres = PostgresOperator(
        task_id='staging_pipeline__store_plants_in_postgres',
        postgres_conn_id='postgres_default',
        sql='dags/sql/tmp/plant_insert.sql'
    )

    # Staging Dependencies
    staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
    
    # Thermal/Nuclear flow
    import_nuclear_clean_data >> import_thermal_clean_data >> create_power_plants_table >> create_plant_persist_sql_query >> store_plants_in_postgres >> staging_end
    
    # Death flow
    create_death_table >> load_data_from_ingestion >> cleanse_death_data >> death_emptiness_check
    death_emptiness_check >> [store_deaths_in_postgres, staging_end]
    store_deaths_in_postgres >> clean_tmp_death_files >> staging_end

    # --- GLOBAL ORCHESTRATION ---
    start_global >> ingestion_start
    ingestion_end >> staging_start
    staging_end >> end_global