from datetime import datetime, timedelta
import logging
import os

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data-eng',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# -----------------------------------------------------------------------------
# Python Callables
# -----------------------------------------------------------------------------

def get_nuclear_data(**context):
    """Extract nuclear plant CSV data from metadata."""
    logging.info("Extracting nuclear plant CSV from metadata...")
    # Reads dags/data/ingestion/nuclear_plants.json, writes dags/data/ingestion/nuclear.csv
    return True

def get_death_resource_list(**context):
    """Fetch the list of death-data resources."""
    logging.info("Fetching death-data resource list from data.gouv.fr...")
    # Fetches URL, saves to dags/data/ingestion/death_resources.json
    return True

def get_death_resources(**context):
    """Download death-data files from the resource list."""
    logging.info("Downloading death-data files (max 5)...")
    # Reads death_resources.json, downloads files to dags/data/ingestion/death_*.txt
    return True

def get_thermal_data(**context):
    """Extract thermal plant CSV data from metadata."""
    logging.info("Extracting thermal plant CSV from metadata...")
    # Reads dags/data/ingestion/thermal_plants.json, writes dags/data/ingestion/thermal_plants_.csv
    return True

def import_nuclear_clean_data(**context):
    """Clean and transform nuclear plant data."""
    logging.info("Cleaning and transforming nuclear plant data...")
    # Reads dags/data/ingestion/nuclear.csv, writes dags/data/staging/nuclear_clean_datas.csv
    return True

def import_thermal_clean_data(**context):
    """Clean and transform thermal plant data."""
    logging.info("Cleaning and transforming thermal plant data...")
    # Reads dags/data/ingestion/thermal_plants_.csv, writes dags/data/staging/thermal_plants_clean.csv
    return True

def load_data_from_ingestion(**context):
    """Load death-data files and track imports in Redis."""
    logging.info("Loading death-data files and tracking imports in Redis...")
    # Reads dags/data/ingestion/death_*.txt, pushes to redis_key:death_raw, tracks in redis_key:imported_death_files
    return True

def cleanse_death_data(**context):
    """Process raw death data and generate SQL insertion statements."""
    logging.info("Processing raw death data and generating SQL...")
    # Reads redis_key:death_raw and dags/data/ingestion/city_geo_loc.csv, writes dags/sql/tmp/death_insert.sql
    return True

def death_emptiness_check(**context):
    """Decide whether death-data persistence should proceed."""
    logging.info("Checking if death data is empty...")
    sql_path = "dags/sql/tmp/death_insert.sql"
    # If file exists and has content, branch to store; otherwise skip to staging_end
    if os.path.exists(sql_path) and os.path.getsize(sql_path) > 0:
        return 'staging_pipeline.store_deaths_in_postgres'
    return 'staging_pipeline.staging_end'

def clean_tmp_death_files(**context):
    """Clean temporary death-data artifacts."""
    logging.info("Cleaning temporary death-data artifacts...")
    # Cleans redis_key:death_raw and dags/sql/tmp/death_insert.sql
    return True

def create_plant_persist_sql_query(**context):
    """Generate SQL insertion statements for plant data."""
    logging.info("Generating SQL insertion statements for plant data...")
    # Reads clean CSVs, writes dags/sql/tmp/plant_insert.sql
    return True

def start_global(**context):
    """Start the top-level pipeline."""
    logging.info("Starting top-level pipeline...")
    return True

def ingestion_end(**context):
    """End the ingestion stage."""
    logging.info("Ingestion stage completed.")
    return True

def staging_start(**context):
    """Start the staging stage."""
    logging.info("Starting staging stage...")
    return True

def staging_end(**context):
    """End the staging stage."""
    logging.info("Staging stage completed.")
    return True

def end_global(**context):
    """Mark completion of the top-level pipeline."""
    logging.info("Top-level pipeline completed.")
    return True

# -----------------------------------------------------------------------------
# DAG Definition
# -----------------------------------------------------------------------------

with DAG(
    dag_id='global_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['government_data', 'staged_etl'],
    description='Process French government death-record and power-plant data through ingestion, cleansing, SQL generation, and PostgreSQL loading.',
) as dag:

    # Control Flow Markers
    start_global_task = PythonOperator(
        task_id='start_global',
        python_callable=start_global,
    )

    ingestion_end_task = PythonOperator(
        task_id='ingestion_pipeline.end',
        python_callable=ingestion_end,
    )

    staging_start_task = PythonOperator(
        task_id='staging_pipeline.start',
        python_callable=staging_start,
    )

    staging_end_task = PythonOperator(
        task_id='staging_pipeline.staging_end',
        python_callable=staging_end,
    )

    end_global_task = PythonOperator(
        task_id='end_global',
        python_callable=end_global,
    )

    # Ingestion Stage Tasks
    get_city_code_geo_task = BashOperator(
        task_id='ingestion_pipeline.get_city_code_geo',
        bash_command='curl -L "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv" -o dags/data/ingestion/city_geo_loc.csv',
    )

    get_nuclear_json_task = BashOperator(
        task_id='ingestion_pipeline.get_nuclear_json',
        bash_command='curl -L "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/" -o dags/data/ingestion/nuclear_plants.json',
    )

    get_nuclear_data_task = PythonOperator(
        task_id='ingestion_pipeline.get_nuclear_data',
        python_callable=get_nuclear_data,
    )

    get_death_resource_list_task = PythonOperator(
        task_id='ingestion_pipeline.get_death_resource_list',
        python_callable=get_death_resource_list,
    )

    get_death_resources_task = PythonOperator(
        task_id='ingestion_pipeline.get_death_resources',
        python_callable=get_death_resources,
    )

    get_thermal_json_task = BashOperator(
        task_id='ingestion_pipeline.get_thermal_json',
        bash_command='curl -L "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/" -o dags/data/ingestion/thermal_plants.json',
    )

    get_thermal_data_task = PythonOperator(
        task_id='ingestion_pipeline.get_thermal_data',
        python_callable=get_thermal_data,
    )

    # Staging Stage Tasks
    import_nuclear_clean_data_task = PythonOperator(
        task_id='staging_pipeline.import_nuclear_clean_data',
        python_callable=import_nuclear_clean_data,
    )

    import_thermal_clean_data_task = PythonOperator(
        task_id='staging_pipeline.import_thermal_clean_data',
        python_callable=import_thermal_clean_data,
    )

    create_power_plants_table_task = PostgresOperator(
        task_id='staging_pipeline.create_power_plants_table',
        sql='dags/sql/create_power_plant_table.sql',
        postgres_conn_id='postgres_default',
    )

    create_death_table_task = PostgresOperator(
        task_id='staging_pipeline.create_death_table',
        sql='dags/sql/create_death_table.sql',
        postgres_conn_id='postgres_default',
    )

    load_data_from_ingestion_task = PythonOperator(
        task_id='staging_pipeline.load_data_from_ingestion',
        python_callable=load_data_from_ingestion,
    )

    cleanse_death_data_task = PythonOperator(
        task_id='staging_pipeline.cleanse_death_data',
        python_callable=cleanse_death_data,
    )

    death_emptiness_check_task = BranchPythonOperator(
        task_id='staging_pipeline.death_emptiness_check',
        python_callable=death_emptiness_check,
    )

    store_deaths_in_postgres_task = PostgresOperator(
        task_id='staging_pipeline.store_deaths_in_postgres',
        sql='dags/sql/tmp/death_insert.sql',
        postgres_conn_id='postgres_default',
    )

    clean_tmp_death_files_task = PythonOperator(
        task_id='staging_pipeline.clean_tmp_death_files',
        python_callable=clean_tmp_death_files,
    )

    create_plant_persist_sql_query_task = PythonOperator(
        task_id='staging_pipeline.create_plant_persist_sql_query',
        python_callable=create_plant_persist_sql_query,
    )

    store_plants_in_postgres_task = PostgresOperator(
        task_id='staging_pipeline.store_plants_in_postgres',
        sql='dags/sql/tmp/plant_insert.sql',
        postgres_conn_id='postgres_default',
    )

    # -----------------------------------------------------------------------------
    # Dependencies
    # -----------------------------------------------------------------------------
    start_global_task >> get_city_code_geo_task
    start_global_task >> get_nuclear_json_task
    start_global_task >> get_death_resource_list_task
    start_global_task >> get_thermal_json_task

    get_nuclear_json_task >> get_nuclear_data_task
    get_death_resource_list_task >> get_death_resources_task
    get_thermal_json_task >> get_thermal_data_task

    get_nuclear_data_task >> ingestion_end_task
    get_death_resources_task >> ingestion_end_task
    get_thermal_data_task >> ingestion_end_task
    get_city_code_geo_task >> ingestion_end_task

    ingestion_end_task >> staging_start_task

    staging_start_task >> import_nuclear_clean_data_task
    staging_start_task >> import_thermal_clean_data_task
    staging_start_task >> create_power_plants_table_task
    staging_start_task >> create_death_table_task

    import_nuclear_clean_data_task >> import_thermal_clean_data_task
    import_thermal_clean_data_task >> create_power_plants_table_task
    create_power_plants_table_task >> create_plant_persist_sql_query_task
    create_plant_persist_sql_query_task >> store_plants_in_postgres_task
    store_plants_in_postgres_task >> staging_end_task

    create_death_table_task >> load_data_from_ingestion_task
    load_data_from_ingestion_task >> cleanse_death_data_task
    cleanse_death_data_task >> death_emptiness_check_task

    death_emptiness_check_task >> staging_end_task
    death_emptiness_check_task >> store_deaths_in_postgres_task
    store_deaths_in_postgres_task >> clean_tmp_death_files_task
    clean_tmp_death_files_task >> staging_end_task

    staging_end_task >> end_global_task