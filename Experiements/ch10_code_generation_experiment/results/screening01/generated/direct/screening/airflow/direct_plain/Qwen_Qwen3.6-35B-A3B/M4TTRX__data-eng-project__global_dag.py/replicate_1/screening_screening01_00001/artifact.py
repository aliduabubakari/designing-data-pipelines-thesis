from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime

# --- Python Callables ---
def get_city_code_geo_cmd():
    return 'curl -sL "https://static.data.gouv.fr/resources/communes-de-france-base-des-codes-postaux/20200309-131459/communes-departement-region.csv" -o dags/data/ingestion/city_geo_loc.csv'

def get_nuclear_json_cmd():
    return 'curl -sL "https://www.data.gouv.fr/api/1/datasets/63587afc1e8e90e9ce487174/" -o dags/data/ingestion/nuclear_plants.json'

def get_thermal_json_cmd():
    return 'curl -sL "https://www.data.gouv.fr/api/1/datasets/63587afb1cc488641390f68e/" -o dags/data/ingestion/thermal_plants.json'

def extract_nuclear_data(**kwargs):
    # Extract nuclear plant CSV from nuclear_plants.json
    pass

def fetch_death_resources(**kwargs):
    # Fetch death-data resource list from data.gouv.fr API
    pass

def download_death_resources(**kwargs):
    # Download death-data files based on resource list (max_resource=5)
    pass

def extract_thermal_data(**kwargs):
    # Extract thermal plant CSV from thermal_plants.json
    pass

def clean_nuclear_data(**kwargs):
    # Clean and transform nuclear plant data to CSV
    pass

def clean_thermal_data(**kwargs):
    # Clean and transform thermal plant data to CSV
    pass

def load_death_data(**kwargs):
    # Load death-data files and track imports in Redis
    pass

def cleanse_death_data_proc(**kwargs):
    # Process raw death data and generate SQL insertion statements
    pass

def check_death_emptiness(**kwargs):
    # Decide whether death-data persistence should proceed based on SQL generation
    return 'store_deaths_in_postgres'

def clean_tmp_files(**kwargs):
    # Clean temporary death-data artifacts and Redis keys
    pass

def generate_plant_sql(**kwargs):
    # Generate SQL insertion statements for plant data from cleaned CSVs
    pass

# --- DAG Definition ---
with DAG(
    dag_id='global_dag',
    default_args={
        'owner': 'data-eng',
        'retries': 1,
        'retry_delay': 10,
        'start_date': datetime(2023, 1, 1),
    },
    schedule_interval=None,
    catchup=False,
    tags=['government_data', 'staged_etl'],
) as dag:

    start_global = PythonOperator(
        task_id='start_global',
        python_callable=lambda: None,
    )

    ingestion_start = PythonOperator(
        task_id='ingestion_start',
        python_callable=lambda: None,
    )

    get_city_code_geo = BashOperator(
        task_id='get_city_code_geo',
        bash_command=get_city_code_geo_cmd(),
    )

    get_nuclear_json = BashOperator(
        task_id='get_nuclear_json',
        bash_command=get_nuclear_json_cmd(),
    )

    get_nuclear_data = PythonOperator(
        task_id='get_nuclear_data',
        python_callable=extract_nuclear_data,
    )

    get_death_resource_list = PythonOperator(
        task_id='get_death_resource_list',
        python_callable=fetch_death_resources,
    )

    get_death_resources = PythonOperator(
        task_id='get_death_resources',
        python_callable=download_death_resources,
    )

    get_thermal_json = BashOperator(
        task_id='get_thermal_json',
        bash_command=get_thermal_json_cmd(),
    )

    get_thermal_data = PythonOperator(
        task_id='get_thermal_data',
        python_callable=extract_thermal_data,
    )

    ingestion_end = PythonOperator(
        task_id='ingestion_end',
        python_callable=lambda: None,
    )

    staging_start = PythonOperator(
        task_id='staging_start',
        python_callable=lambda: None,
    )

    import_nuclear_clean_data = PythonOperator(
        task_id='import_nuclear_clean_data',
        python_callable=clean_nuclear_data,
    )

    import_thermal_clean_data = PythonOperator(
        task_id='import_thermal_clean_data',
        python_callable=clean_thermal_data,
    )

    create_power_plants_table = PostgresOperator(
        task_id='create_power_plants_table',
        postgres_conn_id='postgres_default',
        sql="-- Create power_plants table\nCREATE TABLE IF NOT EXISTS power_plants (id INT PRIMARY KEY, name VARCHAR(255));",
    )

    create_death_table = PostgresOperator(
        task_id='create_death_table',
        postgres_conn_id='postgres_default',
        sql="-- Create deaths table\nCREATE TABLE IF NOT EXISTS deaths (id INT PRIMARY KEY, record_date DATE, location VARCHAR(255));",
    )

    load_data_from_ingestion = PythonOperator(
        task_id='load_data_from_ingestion',
        python_callable=load_death_data,
    )

    cleanse_death_data = PythonOperator(
        task_id='cleanse_death_data',
        python_callable=cleanse_death_data_proc,
    )

    death_emptiness_check = BranchPythonOperator(
        task_id='death_emptiness_check',
        python_callable=check_death_emptiness,
    )

    store_deaths_in_postgres = PostgresOperator(
        task_id='store_deaths_in_postgres',
        postgres_conn_id='postgres_default',
        sql="-- Insert death data from generated SQL\nINSERT INTO deaths SELECT * FROM staging_deaths;",
    )

    clean_tmp_death_files = PythonOperator(
        task_id='clean_tmp_death_files',
        python_callable=clean_tmp_files,
    )

    create_plant_persist_sql_query = PythonOperator(
        task_id='create_plant_persist_sql_query',
        python_callable=generate_plant_sql,
    )

    store_plants_in_postgres = PostgresOperator(
        task_id='store_plants_in_postgres',
        postgres_conn_id='postgres_default',
        sql="-- Insert plant data from generated SQL\nINSERT INTO power_plants SELECT * FROM staging_plants;",
    )

    staging_end = PythonOperator(
        task_id='staging_end',
        python_callable=lambda: None,
    )

    end_global = PythonOperator(
        task_id='end_global',
        python_callable=lambda: None,
    )

    # --- Explicit Dependencies ---
    start_global >> ingestion_start
    ingestion_start >> [get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json]

    get_nuclear_json >> get_nuclear_data
    get_death_resource_list >> get_death_resources
    get_thermal_json >> get_thermal_data

    [get_nuclear_data, get_death_resources, get_thermal_data, get_city_code_geo] >> ingestion_end

    ingestion_end >> staging_start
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

    staging_end >> end_global