from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

with DAG(
    dag_id='global_dag',
    default_args=default_args,
    description='Government Data Integration Pipeline',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['government_data', 'batch', 'staged_etl'],
) as dag:

    # --- Python Callables ---
    def start_global_fn(**kwargs):
        print("Starting global pipeline orchestration...")

    def ingestion_start_fn(**kwargs):
        print("Starting ingestion pipeline stage...")

    def get_nuclear_data_fn(**kwargs):
        print("Extracting nuclear plant CSV data from metadata...")
        return True

    def get_death_resource_list_fn(**kwargs):
        print("Fetching death-data resource list from API...")
        return True

    def get_death_resources_fn(**kwargs):
        print("Downloading death-data files from resource list...")
        return True

    def get_thermal_data_fn(**kwargs):
        print("Extracting thermal plant CSV data from metadata...")
        return True

    def ingestion_end_fn(**kwargs):
        print("Ending ingestion pipeline stage...")

    def staging_start_fn(**kwargs):
        print("Starting staging pipeline stage...")

    def import_nuclear_clean_data_fn(**kwargs):
        print("Cleaning and transforming nuclear plant data...")
        return True

    def import_thermal_clean_data_fn(**kwargs):
        print("Cleaning and transforming thermal plant data...")
        return True

    def load_data_from_ingestion_fn(**kwargs):
        print("Loading death-data files and tracking imports in Redis...")
        return True

    def cleanse_death_data_fn(**kwargs):
        print("Processing raw death data and generating SQL insertion statements...")
        return True

    def death_emptiness_check_fn(**kwargs):
        sql_path = 'dags/sql/tmp/death_insert.sql'
        if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
            return 'staging_store_deaths_in_postgres'
        return 'staging_clean_tmp_death_files'

    def store_deaths_in_postgres_fn(**kwargs):
        print("Inserting death data into PostgreSQL...")
        return True

    def clean_tmp_death_files_fn(**kwargs):
        print("Cleaning temporary death-data artifacts...")
        return True

    def create_plant_persist_sql_query_fn(**kwargs):
        print("Generating SQL insertion statements for plant data...")
        return True

    def store_plants_in_postgres_fn(**kwargs):
        print("Inserting plant data into PostgreSQL...")
        return True

    def staging_end_fn(**kwargs):
        print("Ending staging pipeline stage...")

    def end_global_fn(**kwargs):
        print("Global pipeline completed successfully.")

    # --- Task Definitions ---
    start_global = PythonOperator(
        task_id='start_global',
        python_callable=start_global_fn,
    )

    ingestion_start = PythonOperator(
        task_id='ingestion_start',
        python_callable=ingestion_start_fn,
    )

    get_city_code_geo = BashOperator(
        task_id='ingestion_get_city_code_geo',
        bash_command='mkdir -p dags/data/ingestion && curl -sL "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv" -o dags/data/ingestion/city_geo_loc.csv',
    )

    get_nuclear_json = BashOperator(
        task_id='ingestion_get_nuclear_json',
        bash_command='mkdir -p dags/data/ingestion && curl -sL "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/" -o dags/data/ingestion/nuclear_plants.json',
    )

    get_death_resource_list = PythonOperator(
        task_id='ingestion_get_death_resource_list',
        python_callable=get_death_resource_list_fn,
    )

    get_thermal_json = BashOperator(
        task_id='ingestion_get_thermal_json',
        bash_command='mkdir -p dags/data/ingestion && curl -sL "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/" -o dags/data/ingestion/thermal_plants.json',
    )

    get_nuclear_data = PythonOperator(
        task_id='ingestion_get_nuclear_data',
        python_callable=get_nuclear_data_fn,
    )

    get_death_resources = PythonOperator(
        task_id='ingestion_get_death_resources',
        python_callable=get_death_resources_fn,
    )

    get_thermal_data = PythonOperator(
        task_id='ingestion_get_thermal_data',
        python_callable=get_thermal_data_fn,
    )

    ingestion_end = PythonOperator(
        task_id='ingestion_end',
        python_callable=ingestion_end_fn,
    )

    staging_start = PythonOperator(
        task_id='staging_start',
        python_callable=staging_start_fn,
    )

    import_nuclear_clean_data = PythonOperator(
        task_id='staging_import_nuclear_clean_data',
        python_callable=import_nuclear_clean_data_fn,
    )

    import_thermal_clean_data = PythonOperator(
        task_id='staging_import_thermal_clean_data',
        python_callable=import_thermal_clean_data_fn,
    )

    create_power_plants_table = PostgresOperator(
        task_id='staging_create_power_plants_table',
        postgres_conn_id='postgres_default',
        sql='CREATE TABLE IF NOT EXISTS power_plants (id SERIAL PRIMARY KEY, name VARCHAR(255), type VARCHAR(50), capacity_mw FLOAT);',
    )

    create_death_table = PostgresOperator(
        task_id='staging_create_death_table',
        postgres_conn_id='postgres_default',
        sql='CREATE TABLE IF NOT EXISTS deaths (id SERIAL PRIMARY KEY, date DATE, location VARCHAR(255), details TEXT);',
    )

    load_data_from_ingestion = PythonOperator(
        task_id='staging_load_data_from_ingestion',
        python_callable=load_data_from_ingestion_fn,
    )

    cleanse_death_data = PythonOperator(
        task_id='staging_cleanse_death_data',
        python_callable=cleanse_death_data_fn,
    )

    death_emptiness_check = BranchPythonOperator(
        task_id='staging_death_emptiness_check',
        python_callable=death_emptiness_check_fn,
    )

    store_deaths_in_postgres = PostgresOperator(
        task_id='staging_store_deaths_in_postgres',
        postgres_conn_id='postgres_default',
        sql='INSERT INTO deaths (date, location, details) VALUES (CURRENT_DATE, \'Paris\', \'Test\');',
    )

    clean_tmp_death_files = PythonOperator(
        task_id='staging_clean_tmp_death_files',
        python_callable=clean_tmp_death_files_fn,
    )

    create_plant_persist_sql_query = PythonOperator(
        task_id='staging_create_plant_persist_sql_query',
        python_callable=create_plant_persist_sql_query_fn,
    )

    store_plants_in_postgres = PostgresOperator(
        task_id='staging_store_plants_in_postgres',
        postgres_conn_id='postgres_default',
        sql='INSERT INTO power_plants (name, type, capacity_mw) VALUES (\'Plant A\', \'Nuclear\', 1000.0);',
    )

    staging_end = PythonOperator(
        task_id='staging_end',
        python_callable=staging_end_fn,
    )

    end_global = PythonOperator(
        task_id='end_global',
        python_callable=end_global_fn,
    )

    # --- Dependencies ---
    start_global >> ingestion_start
    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]
    get_nuclear_json >> get_nuclear_data
    get_death_resource_list >> get_death_resources
    get_thermal_json >> get_thermal_data
    [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end
    ingestion_end >> staging_start
    staging_start >> [import_nuclear_clean_data, import_thermal_clean_data, create_power_plants_table, create_death_table]
    import_nuclear_clean_data >> import_thermal_clean_data
    import_thermal_clean_data >> create_power_plants_table
    create_power_plants_table >> create_plant_persist_sql_query
    create_plant_persist_sql_query >> store_plants_in_postgres
    store_plants_in_postgres >> staging_end
    create_death_table >> load_data_from_ingestion
    load_data_from_ingestion >> cleanse_death_data
    cleanse_death_data >> death_emptiness_check
    death_emptiness_check >> [store_deaths_in_postgres, clean_tmp_death_files]
    store_deaths_in_postgres >> staging_end
    clean_tmp_death_files >> staging_end
    staging_end >> end_global